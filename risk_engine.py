"""risk/risk_engine.py

Risk Engine — o adulto na sala.

Responsabilidades:
  - Validar se um sinal pode virar ordem (tamanho, drawdown, funding).
  - Calcular tamanho de posição via % de risco fixo (Kelly fracionário).
  - ATR-based stop loss.
  - Kill switch global por drawdown.
  - Métricas de performance (winrate, profit factor, sharpe, max DD).

Não faz I/O. Não faz WebSocket. Só matemática.
"""

from __future__ import annotations

import math
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, List, Optional

import numpy as np

from config import settings as cfg
from microstructure.shadowglass import HaltReason, MicrostructureSignal


# ---------------------------------------------------------------------------
# Resultado de validação de risco
# ---------------------------------------------------------------------------

@dataclass
class RiskDecision:
    approved:      bool
    reject_reason: str = ""
    size_btc:      float = 0.0
    stop_price:    float = 0.0   # preço de stop sugerido
    risk_usd:      float = 0.0   # USD em risco neste trade


# ---------------------------------------------------------------------------
# Trade record para métricas
# ---------------------------------------------------------------------------

@dataclass
class TradeRecord:
    route:          str
    entry_price:    float
    exit_price:     float
    size_btc:       float
    pnl_usd:        float        # realizado (positivo = lucro)
    net_edge_pct:   float
    ts:             float = field(default_factory=time.time)


# ---------------------------------------------------------------------------
# Métricas de performance
# ---------------------------------------------------------------------------

@dataclass
class PerformanceMetrics:
    total_trades:   int   = 0
    wins:           int   = 0
    losses:         int   = 0
    gross_profit:   float = 0.0
    gross_loss:     float = 0.0
    peak_equity:    float = 0.0
    current_equity: float = 0.0
    max_drawdown:   float = 0.0   # absoluto em USD
    max_drawdown_pct: float = 0.0

    @property
    def winrate(self) -> float:
        if self.total_trades == 0:
            return 0.0
        return self.wins / self.total_trades

    @property
    def profit_factor(self) -> float:
        if self.gross_loss == 0.0:
            return float("inf") if self.gross_profit > 0 else 0.0
        return self.gross_profit / abs(self.gross_loss)

    def to_dict(self) -> dict:
        return {
            "total_trades":     self.total_trades,
            "winrate":          round(self.winrate, 4),
            "profit_factor":    round(self.profit_factor, 4),
            "gross_profit_usd": round(self.gross_profit, 2),
            "gross_loss_usd":   round(self.gross_loss, 2),
            "max_drawdown_usd": round(self.max_drawdown, 2),
            "max_drawdown_pct": round(self.max_drawdown_pct, 4),
            "current_equity":   round(self.current_equity, 2),
        }


# ---------------------------------------------------------------------------
# Motor de risco
# ---------------------------------------------------------------------------

class RiskEngine:
    """
    Stateful: mantém equity curve e histórico de trades.
    initial_equity em USD.
    """

    def __init__(self, initial_equity_usd: float) -> None:
        self._initial_equity = initial_equity_usd
        self._equity         = initial_equity_usd
        self._peak_equity    = initial_equity_usd
        self._global_halt    = False
        self._halt_reason    = ""

        self._trade_history: Deque[TradeRecord] = deque(maxlen=cfg.METRICS_WINDOW)
        self._atr_buf: List[float] = []   # últimas n velas de range para ATR proxy
        self._metrics = PerformanceMetrics(
            peak_equity=initial_equity_usd,
            current_equity=initial_equity_usd,
        )

        # Funding rate cache (atualizado externamente)
        self._funding_rate: float = 0.0

    # ------------------------------------------------------------------
    # API principal
    # ------------------------------------------------------------------

    def validate(
        self,
        entry_price: float,
        micro_signal: MicrostructureSignal,
        available_vol_btc: float,
    ) -> RiskDecision:
        """
        Verifica se um sinal pode virar trade.
        Retorna RiskDecision com tamanho aprovado ou rejeição fundamentada.
        """

        # 1. Kill switch global
        if self._global_halt:
            return RiskDecision(approved=False, reject_reason=f"GLOBAL_HALT: {self._halt_reason}")

        # 2. Microestrutura não está limpa
        if not micro_signal.is_clean:
            return RiskDecision(approved=False, reject_reason=f"MICRO: {micro_signal.halt.value}")

        # 3. Funding rate muito negativo (custo de carregar posição long)
        if cfg.FUNDING_CHECK_ENABLED and self._funding_rate < cfg.MIN_FUNDING_RATE:
            return RiskDecision(
                approved=False,
                reject_reason=f"FUNDING_RATE={self._funding_rate:.5f} abaixo do mínimo",
            )

        # 4. Cálculo de tamanho: risco fixo em USD
        risk_usd = self._equity * cfg.MAX_RISK_PER_TRADE_PCT
        atr = self._estimate_atr(entry_price)
        stop_distance = atr * cfg.ATR_STOP_MULTIPLIER

        if stop_distance < 1e-9:
            return RiskDecision(approved=False, reject_reason="ATR inválido (mercado parado?)")

        size_btc = risk_usd / stop_distance

        # 5. Limites absolutos de tamanho
        size_btc = min(size_btc, cfg.MAX_POSITION_BTC, available_vol_btc * 0.5)
        # Não consome mais que 50% do volume disponível — impacto de mercado mínimo.

        if size_btc < 0.001:
            return RiskDecision(approved=False, reject_reason="Tamanho muito pequeno (<0.001 BTC)")

        stop_price = entry_price - stop_distance   # long. Para short inverter.

        return RiskDecision(
            approved=True,
            size_btc=round(size_btc, 4),
            stop_price=round(stop_price, 2),
            risk_usd=round(risk_usd, 2),
        )

    def record_trade(self, record: TradeRecord) -> None:
        """Registra resultado de um trade e atualiza métricas."""
        self._trade_history.append(record)
        self._equity += record.pnl_usd

        # Atualiza métricas
        m = self._metrics
        m.total_trades   += 1
        m.current_equity  = self._equity

        if record.pnl_usd > 0:
            m.wins         += 1
            m.gross_profit += record.pnl_usd
        else:
            m.losses       += 1
            m.gross_loss   += record.pnl_usd

        # Drawdown
        if self._equity > self._peak_equity:
            self._peak_equity = self._equity
            m.peak_equity  = self._equity

        dd_abs = self._peak_equity - self._equity
        dd_pct = dd_abs / (self._peak_equity + 1e-9)

        if dd_abs > m.max_drawdown:
            m.max_drawdown     = dd_abs
            m.max_drawdown_pct = dd_pct

        # Kill switch por drawdown
        if dd_pct >= cfg.MAX_DRAWDOWN_PCT:
            self._global_halt = True
            self._halt_reason = f"MAX_DRAWDOWN {dd_pct:.1%} atingido"

    def update_funding_rate(self, rate: float) -> None:
        self._funding_rate = rate

    def feed_price(self, price: float) -> None:
        """
        Alimenta preço para cálculo de ATR.
        Chame periodicamente (ex: a cada tick de kline ou a cada N aggTrades).
        Aqui usamos range simples entre ticks como proxy.
        """
        self._atr_buf.append(price)
        if len(self._atr_buf) > 30:
            self._atr_buf.pop(0)

    @property
    def metrics(self) -> PerformanceMetrics:
        return self._metrics

    @property
    def is_halted(self) -> bool:
        return self._global_halt

    @property
    def halt_reason(self) -> str:
        return self._halt_reason

    def force_halt(self, reason: str) -> None:
        """Kill switch externo (ex: vindo do ADK cloud)."""
        self._global_halt = True
        self._halt_reason = reason

    def resume(self) -> None:
        """Só chamar após revisão manual."""
        self._global_halt = False
        self._halt_reason = ""

    # ------------------------------------------------------------------
    # Internos
    # ------------------------------------------------------------------

    def _estimate_atr(self, current_price: float) -> float:
        """
        ATR simples baseado em range de preços recentes.
        Em produção, use klines de 1min do WebSocket para ATR real.
        """
        if len(self._atr_buf) < 5:
            # Fallback conservador: 0.1% do preço
            return current_price * 0.001

        prices = np.array(self._atr_buf, dtype=np.float64)
        diffs  = np.abs(np.diff(prices))
        return float(np.mean(diffs)) if len(diffs) > 0 else current_price * 0.001
