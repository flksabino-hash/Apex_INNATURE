"""core/citadel_apex_core.py

Citadel APEX Core — motor de arbitragem cross-exchange com microestrutura integrada.

Pipeline:
  Binance WS (bookTicker) ──┐
  Bybit   WS (orderbook.1) ──┤─→ L2State → [Shadowglass] → [Risk Engine] → Signal Queue → Executor
  Binance WS (aggTrade) ────┘

Invariantes do hot path:
  - Zero chamadas de rede além dos WebSockets de dados.
  - Zero LLM. Zero bloqueios síncronos.
  - Stale data → rejeição imediata, sem discussão.
  - Spoof / divergência → HALT antes de avaliar edge.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Optional

import websockets

from config import settings as cfg
from microstructure.shadowglass import (
    AggrTrade,
    HaltReason,
    L2Snapshot,
    MicrostructureSignal,
    Shadowglass,
)
from risk.risk_engine import RiskDecision, RiskEngine, TradeRecord

log = logging.getLogger("citadel.core")


# ---------------------------------------------------------------------------
# Modelos de estado de mercado
# ---------------------------------------------------------------------------

@dataclass
class BookTick:
    """Estado atual do top-of-book de uma exchange."""
    bid:     float = 0.0
    ask:     float = float("inf")
    bid_vol: float = 0.0
    ask_vol: float = 0.0
    ts:      float = 0.0

    def is_fresh(self) -> bool:
        return (time.time() - self.ts) <= cfg.MAX_DATA_AGE_S

    def is_valid(self) -> bool:
        return self.bid > 0 and self.ask < float("inf") and self.bid < self.ask


@dataclass
class MarketRegime:
    """Cache da decisão cloud (atualizado pelo poller, lido pelo hot path)."""
    allow_trading: bool  = True
    max_size_btc:  float = cfg.MAX_POSITION_BTC
    strategy:      str   = "PAPER" if cfg.PAPER_TRADING else "LIVE"
    reason:        str   = ""
    updated_ts:    float = 0.0


@dataclass
class Signal:
    """Sinal de arbitragem pronto para execução."""
    route:       str
    entry_price: float
    exit_price:  float
    avail_vol:   float
    net_edge:    float
    raw_edge:    float
    size_btc:    float   = 0.0   # preenchido pelo Risk Engine
    stop_price:  float   = 0.0
    risk_usd:    float   = 0.0
    micro:       Optional[MicrostructureSignal] = None
    ts:          float   = field(default_factory=time.time)


# ---------------------------------------------------------------------------
# Motor principal
# ---------------------------------------------------------------------------

class CitadelApexCore:
    """
    Orquestra o hot path completo:
      1. Recebe bookTick de Binance e Bybit.
      2. Manda snapshot L2 para o Shadowglass.
      3. Se Shadowglass OK → avalia edge de arbitragem.
      4. Se edge > threshold → Risk Engine valida tamanho.
      5. Se aprovado → empurra Signal para a fila de execução.
    """

    def __init__(
        self,
        risk_engine: RiskEngine,
        shadowglass: Shadowglass,
        regime: MarketRegime,
        signal_queue: asyncio.Queue[Signal],
    ) -> None:
        self._risk    = risk_engine
        self._shadow  = shadowglass
        self._regime  = regime
        self._queue   = signal_queue

        self.binance = BookTick()
        self.bybit   = BookTick()

        self._last_signal_ts: float = 0.0

        # Cache do último sinal de microestrutura (para o oracle FastAPI)
        self._last_micro: MicrostructureSignal = MicrostructureSignal()

    # ------------------------------------------------------------------
    # Entrada de dados — chamados pelos workers de WS
    # ------------------------------------------------------------------

    async def on_binance_tick(self, bid: float, ask: float, bid_vol: float, ask_vol: float) -> None:
        self.binance = BookTick(bid=bid, ask=ask, bid_vol=bid_vol, ask_vol=ask_vol, ts=time.time())
        self._risk.feed_price((bid + ask) / 2.0)
        await self._evaluate()

    async def on_bybit_tick(self, bid: float, ask: float, bid_vol: float, ask_vol: float) -> None:
        self.bybit = BookTick(bid=bid, ask=ask, bid_vol=bid_vol, ask_vol=ask_vol, ts=time.time())
        await self._evaluate()

    def on_agg_trade(self, price: float, qty: float, is_buyer_maker: bool) -> None:
        self._shadow.on_agg_trade(AggrTrade(price=price, qty=qty, is_buyer_maker=is_buyer_maker))

    def update_l2_snapshot(self, snap: L2Snapshot) -> None:
        """Chamado quando há depth5 disponível (opcional, enriquece o Shadowglass)."""
        self._last_micro = self._shadow.on_l2(snap)

    # ------------------------------------------------------------------
    # Hot path de avaliação
    # ------------------------------------------------------------------

    async def _evaluate(self) -> None:
        now = time.time()
        b, y = self.binance, self.bybit

        # Stale data → sai cedo
        if not (b.is_fresh() and y.is_fresh()):
            return

        # Dados inválidos → sai cedo
        if not (b.is_valid() and y.is_valid()):
            return

        # Regime cloud diz para parar
        if not self._regime.allow_trading:
            return

        # Kill switch de risco
        if self._risk.is_halted:
            return

        # Microestrutura sinaliza problema
        micro = self._last_micro
        if not micro.is_clean:
            log.debug("[HALT] microestrutura: %s", micro.halt.value)
            return

        # Cooldown entre sinais
        if (now - self._last_signal_ts) < cfg.MIN_SIGNAL_COOLDOWN_S:
            return

        # Calcula edges cross-exchange
        # Route 1: compra Binance (ask), vende Bybit (bid)
        raw_1 = (y.bid - b.ask) / b.ask
        net_1 = raw_1 - cfg.TOTAL_ROUND_TRIP_FEE

        # Route 2: compra Bybit (ask), vende Binance (bid)
        raw_2 = (b.bid - y.ask) / y.ask
        net_2 = raw_2 - cfg.TOTAL_ROUND_TRIP_FEE

        if net_1 > cfg.MIN_NET_EDGE:
            await self._build_and_queue(
                route="BUY_BINANCE_SELL_BYBIT",
                entry_price=b.ask,
                exit_price=y.bid,
                avail_vol=min(b.ask_vol, y.bid_vol),
                raw_edge=raw_1,
                net_edge=net_1,
                micro=micro,
                now=now,
            )
        elif net_2 > cfg.MIN_NET_EDGE:
            await self._build_and_queue(
                route="BUY_BYBIT_SELL_BINANCE",
                entry_price=y.ask,
                exit_price=b.bid,
                avail_vol=min(y.ask_vol, b.bid_vol),
                raw_edge=raw_2,
                net_edge=net_2,
                micro=micro,
                now=now,
            )

    async def _build_and_queue(
        self,
        route: str,
        entry_price: float,
        exit_price: float,
        avail_vol: float,
        raw_edge: float,
        net_edge: float,
        micro: MicrostructureSignal,
        now: float,
    ) -> None:
        decision: RiskDecision = self._risk.validate(
            entry_price=entry_price,
            micro_signal=micro,
            available_vol_btc=avail_vol,
        )

        if not decision.approved:
            log.debug("[RISK_REJECT] %s | %s", route, decision.reject_reason)
            return

        signal = Signal(
            route=route,
            entry_price=entry_price,
            exit_price=exit_price,
            avail_vol=avail_vol,
            net_edge=net_edge,
            raw_edge=raw_edge,
            size_btc=decision.size_btc,
            stop_price=decision.stop_price,
            risk_usd=decision.risk_usd,
            micro=micro,
            ts=now,
        )

        try:
            self._queue.put_nowait(signal)
            self._last_signal_ts = now
            log.info(
                "[SIGNAL] %s | edge=%.3f%% | size=%.4f BTC | risk=%.2f USD",
                route, net_edge * 100.0, decision.size_btc, decision.risk_usd,
            )
        except asyncio.QueueFull:
            log.warning("[QUEUE_FULL] sinal descartado — executor está sobrecarregado")

    @property
    def last_micro(self) -> MicrostructureSignal:
        return self._last_micro


# ---------------------------------------------------------------------------
# Workers de WebSocket
# ---------------------------------------------------------------------------

async def binance_bookticker_worker(core: CitadelApexCore) -> None:
    async with websockets.connect(
        cfg.BINANCE_WS_URL, ping_interval=15, ping_timeout=15
    ) as ws:
        log.info("[BINANCE] bookTicker conectado")
        async for raw in ws:
            d = json.loads(raw)
            await core.on_binance_tick(
                bid=float(d["b"]),
                ask=float(d["a"]),
                bid_vol=float(d.get("B", 0.0)),
                ask_vol=float(d.get("A", 0.0)),
            )


async def binance_aggtrade_worker(core: CitadelApexCore) -> None:
    async with websockets.connect(
        cfg.BINANCE_AGTRADE_WS_URL, ping_interval=15, ping_timeout=15
    ) as ws:
        log.info("[BINANCE] aggTrade conectado")
        async for raw in ws:
            d = json.loads(raw)
            core.on_agg_trade(
                price=float(d["p"]),
                qty=float(d["q"]),
                is_buyer_maker=bool(d["m"]),
            )


async def bybit_orderbook_worker(core: CitadelApexCore) -> None:
    async with websockets.connect(
        cfg.BYBIT_WS_URL, ping_interval=15, ping_timeout=15
    ) as ws:
        log.info("[BYBIT] orderbook conectado")
        await ws.send(json.dumps(cfg.BYBIT_SUBSCRIBE))
        async for raw in ws:
            d = json.loads(raw)
            if "data" not in d:
                continue
            payload = d["data"]
            bids = payload.get("b", [])
            asks = payload.get("a", [])
            if not (bids or asks):
                continue

            bid = float(bids[0][0]) if bids else 0.0
            bid_vol = float(bids[0][1]) if bids else 0.0
            ask = float(asks[0][0]) if asks else float("inf")
            ask_vol = float(asks[0][1]) if asks else 0.0

            await core.on_bybit_tick(bid=bid, ask=ask, bid_vol=bid_vol, ask_vol=ask_vol)

            # Constrói L2Snapshot para o Shadowglass com todos os níveis disponíveis
            snap = L2Snapshot(
                bids=[(float(p), float(q)) for p, q in bids],
                asks=[(float(p), float(q)) for p, q in asks],
            )
            core.update_l2_snapshot(snap)


# ---------------------------------------------------------------------------
# Wrapper resiliente (reconecta infinitamente sem derrubar o processo)
# ---------------------------------------------------------------------------

async def resilient(name: str, coro_factory, *args) -> None:
    while True:
        try:
            log.info("[%s] iniciando", name)
            await coro_factory(*args)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("[%s] erro: %s — reconectando em 1s", name, exc)
            await asyncio.sleep(1.0)
