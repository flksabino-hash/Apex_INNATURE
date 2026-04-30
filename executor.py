"""execution/executor.py

Executor FIFO — consome Signal Queue e simula (ou executa) trades.

Paper mode: simula fill com slippage e latência, registra no Risk Engine.
Live mode:  stub para API REST da exchange. Você implementa aqui.

Design:
  - Um consumidor por fila (FIFO puro).
  - Re-verifica freshness após latência simulada.
  - Modelo de fill conservador: slippage pelo delta de preço entre sinal e execução.
  - Nunca assume fill otimista.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Callable

from config import settings as cfg
from core.citadel_apex_core import CitadelApexCore, Signal
from risk.risk_engine import RiskEngine, TradeRecord

log = logging.getLogger("citadel.executor")


# ---------------------------------------------------------------------------
# Simulador FIFO (paper trading)
# ---------------------------------------------------------------------------

async def fifo_paper_executor(
    core: CitadelApexCore,
    risk: RiskEngine,
    queue: asyncio.Queue[Signal],
) -> None:
    log.info("[EXEC] Paper executor online | modo=%s", "PAPER" if cfg.PAPER_TRADING else "LIVE")

    while True:
        signal: Signal = await queue.get()

        try:
            # Simula latência de transporte + decisão
            await asyncio.sleep(cfg.SIMULATED_LATENCY_S)

            now = time.time()
            age_ms = (now - signal.ts) * 1000.0
            b = core.binance
            y = core.bybit

            # Re-verifica stale após delay
            if not (b.is_fresh() and y.is_fresh()):
                _log_reject(signal, "STALE_AFTER_DELAY", age_ms)
                continue

            # Kill switch ainda ativo?
            if risk.is_halted:
                _log_reject(signal, f"RISK_HALTED: {risk.halt_reason}", age_ms)
                continue

            # Calcula slippage pelo movimento de preço desde o sinal
            entry_slip, exit_slip = _compute_slippage(signal, b, y)
            slippage_pct = entry_slip + exit_slip
            realized_edge = signal.net_edge - slippage_pct

            if realized_edge <= 0:
                log.info(
                    "[EVAPORATED] %s | realized=%.3f%% | slip=%.3f%% | age=%.0fms",
                    signal.route, realized_edge * 100.0, slippage_pct * 100.0, age_ms,
                )
                continue

            # Calcula PnL simulado
            pnl_usd = _estimate_pnl(signal, realized_edge)

            record = TradeRecord(
                route=signal.route,
                entry_price=signal.entry_price,
                exit_price=signal.exit_price,
                size_btc=signal.size_btc,
                pnl_usd=pnl_usd,
                net_edge_pct=realized_edge,
            )
            risk.record_trade(record)

            log.info(
                "[FILL] %s | realized=%.3f%% | net=%.3f%% | slip=%.3f%% | "
                "size=%.4f BTC | pnl=%.2f USD | age=%.0fms | q=%d",
                signal.route,
                realized_edge * 100.0,
                signal.net_edge * 100.0,
                slippage_pct * 100.0,
                signal.size_btc,
                pnl_usd,
                age_ms,
                queue.qsize(),
            )

            # Log de métricas periódico
            if risk.metrics.total_trades % 10 == 0:
                m = risk.metrics
                log.info(
                    "[METRICS] trades=%d | winrate=%.1f%% | PF=%.2f | maxDD=%.2f%% | equity=%.2f USD",
                    m.total_trades,
                    m.winrate * 100.0,
                    m.profit_factor,
                    m.max_drawdown_pct * 100.0,
                    m.current_equity,
                )

        except Exception as exc:
            log.exception("[EXEC] erro inesperado: %s", exc)
        finally:
            queue.task_done()


# ---------------------------------------------------------------------------
# Stub de execução live
# ---------------------------------------------------------------------------

async def live_executor(
    core: CitadelApexCore,
    risk: RiskEngine,
    queue: asyncio.Queue[Signal],
) -> None:
    """
    TODO: implementar com aiohttp + REST da exchange.

    Checklist antes de ligar:
      [ ] API keys em variável de ambiente (nunca hardcoded)
      [ ] Testnet validado por ≥ 1 semana
      [ ] Hedging simultâneo nas duas legs (ou aceitar leg risk)
      [ ] Circuit breaker de conectividade (se não confirmar fill em Xms → cancela)
      [ ] Reconciliação de posição a cada 60s
    """
    log.critical("[LIVE] executor LIVE não implementado. Use paper primeiro.")
    raise NotImplementedError("Implemente live_executor antes de ir ao ar.")


# ---------------------------------------------------------------------------
# Helpers privados
# ---------------------------------------------------------------------------

def _compute_slippage(signal: Signal, b, y) -> tuple[float, float]:
    """Slippage = diferença entre preço no sinal e preço atual."""
    entry_slip = 0.0
    exit_slip  = 0.0

    if signal.route == "BUY_BINANCE_SELL_BYBIT":
        # Entramos no ask da Binance; se subiu, pagamos mais caro
        if b.ask > 0:
            entry_slip = max(0.0, (b.ask - signal.entry_price) / signal.entry_price)
        # Saímos no bid da Bybit; se caiu, recebemos menos
        if y.bid > 0:
            exit_slip = max(0.0, (signal.exit_price - y.bid) / signal.exit_price)
    else:
        if y.ask > 0:
            entry_slip = max(0.0, (y.ask - signal.entry_price) / signal.entry_price)
        if b.bid > 0:
            exit_slip = max(0.0, (signal.exit_price - b.bid) / signal.exit_price)

    return entry_slip, exit_slip


def _estimate_pnl(signal: Signal, realized_edge: float) -> float:
    """PnL estimado em USD: edge * notional - fees."""
    notional = signal.size_btc * signal.entry_price
    gross    = notional * realized_edge
    fees     = notional * cfg.TOTAL_ROUND_TRIP_FEE
    return round(gross - fees, 4)


def _log_reject(signal: Signal, reason: str, age_ms: float) -> None:
    log.warning(
        "[REJECTED] %s | %s | edge=%.3f%% | age=%.0fms",
        signal.route, reason, signal.net_edge * 100.0, age_ms,
    )
