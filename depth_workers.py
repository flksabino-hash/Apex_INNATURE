"""core/depth_workers.py

Workers de profundidade real de book — alimentam o Shadowglass com dados concretos.

Binance depth5@100ms:
  - Stream dedicado: btcusdt@depth5@100ms
  - Payload: {"lastUpdateId": N, "bids": [["p","q"],...], "asks": [...]}
  - 5 níveis, atualiza a cada 100ms
  - Snapshot completo (não delta) — ideal para o Shadowglass

Bybit orderbook.50 (opcional, mais granular):
  - Primeiro msg = snapshot completo
  - Msgs seguintes = deltas (qty=0 significa remoção do nível)
  - Mantemos estado local e mandamos snapshot atualizado ao Shadowglass

Por que dois streams de depth além do bookTicker?
  bookTicker = só top-of-book, velocidade máxima → usado pelo motor de arbitragem
  depth5/50   = 5-50 níveis, 100ms → usado pelo Shadowglass para OFI, Depletion, Spoof
  Separar os dois evita que a lentidão do Shadowglass contamine o hot path de arb.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Dict, List, Tuple

import websockets

from config import settings as cfg
from core.citadel_apex_core import CitadelApexCore
from microstructure.shadowglass import L2Snapshot

log = logging.getLogger("citadel.depth")


# ---------------------------------------------------------------------------
# Binance depth5@100ms
# ---------------------------------------------------------------------------

async def binance_depth5_worker(core: CitadelApexCore) -> None:
    """
    Recebe snapshots completos de 5 níveis da Binance a cada 100ms.
    Monta L2Snapshot e entrega ao Shadowglass via core.update_l2_snapshot().
    Não toca no motor de arbitragem — só microestrutura.
    """
    async with websockets.connect(
        cfg.BINANCE_DEPTH5_WS_URL,
        ping_interval=15,
        ping_timeout=15,
    ) as ws:
        log.info("[DEPTH] Binance depth5@100ms conectado")

        async for raw in ws:
            data = json.loads(raw)

            bids_raw = data.get("bids", [])
            asks_raw = data.get("asks", [])

            if not bids_raw and not asks_raw:
                continue

            snap = L2Snapshot(
                bids=[(float(p), float(q)) for p, q in bids_raw if float(q) > 0],
                asks=[(float(p), float(q)) for p, q in asks_raw if float(q) > 0],
                ts=time.time(),
            )

            core.update_l2_snapshot(snap)


# ---------------------------------------------------------------------------
# Bybit orderbook.50 (opcional — mais granular para spoof detection)
# ---------------------------------------------------------------------------

class BybitOrderbookState:
    """
    Mantém estado local do book da Bybit aplicando deltas.
    Bybit manda snapshot no primeiro msg e deltas nos seguintes.
    qty == "0" significa remover o nível.
    """

    def __init__(self) -> None:
        self._bids: Dict[float, float] = {}  # price → qty
        self._asks: Dict[float, float] = {}
        self._initialized = False

    def apply(self, data: dict, msg_type: str) -> L2Snapshot:
        bids_update = data.get("b", [])
        asks_update = data.get("a", [])

        if msg_type == "snapshot" or not self._initialized:
            self._bids = {float(p): float(q) for p, q in bids_update if float(q) > 0}
            self._asks = {float(p): float(q) for p, q in asks_update if float(q) > 0}
            self._initialized = True
        else:
            # Delta: qty=0 → remove; qty>0 → upsert
            for p, q in bids_update:
                price, qty = float(p), float(q)
                if qty == 0.0:
                    self._bids.pop(price, None)
                else:
                    self._bids[price] = qty

            for p, q in asks_update:
                price, qty = float(p), float(q)
                if qty == 0.0:
                    self._asks.pop(price, None)
                else:
                    self._asks[price] = qty

        sorted_bids = sorted(self._bids.items(), key=lambda x: -x[0])
        sorted_asks = sorted(self._asks.items(), key=lambda x: x[0])

        return L2Snapshot(
            bids=sorted_bids[:10],
            asks=sorted_asks[:10],
            ts=time.time(),
        )


async def bybit_depth50_worker(core: CitadelApexCore) -> None:
    """
    Orderbook.50 da Bybit com aplicação de deltas.
    Mais granular → melhor para spoof detection em ordens grandes.
    Opcional: o sistema funciona só com o depth5 da Binance.
    """
    state = BybitOrderbookState()

    async with websockets.connect(
        cfg.BYBIT_WS_URL,
        ping_interval=15,
        ping_timeout=15,
    ) as ws:
        log.info("[DEPTH] Bybit orderbook.50 conectado")
        await ws.send(json.dumps(cfg.BYBIT_DEPTH_SUBSCRIBE))

        async for raw in ws:
            data = json.loads(raw)

            if "data" not in data:
                continue

            msg_type = data.get("type", "delta")   # "snapshot" ou "delta"
            snap = state.apply(data["data"], msg_type)
            core.update_l2_snapshot(snap)
