"""microstructure/shadowglass.py

Shadowglass v2026 — camada de microestrutura.

Sinais calculados:
  - OFI  (Order Flow Imbalance) via delta de L2
  - TFI  (Trade Flow Imbalance) via aggTrade
  - Cancel Velocity
  - Book Depletion
  - Divergência OFI vs TFI
  - Spoof Detection (evaporação brusca de volume)

Design:
  - Numpy para janelas rolling. Sem pandas no hot path (overhead desnecessário).
  - Todas as funções são puras ou operam sobre RingBuffer próprio.
  - Nenhuma chamada de rede ou I/O aqui. Só cálculo.
"""

from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Deque, List, Optional, Tuple

import numpy as np

from config import settings as cfg


# ---------------------------------------------------------------------------
# Enums de alerta
# ---------------------------------------------------------------------------

class HaltReason(Enum):
    OK              = "OK"
    SPOOF_DETECTED  = "HALT_SPOOF"
    OFI_TFI_DIV     = "HALT_OFI_TFI_DIVERGENCE"
    BOOK_DEPLETION  = "HALT_BOOK_DEPLETION"
    CANCEL_VELOCITY = "HALT_CANCEL_VELOCITY"
    FAT_TAIL        = "HALT_FAT_TAIL"
    RUG_RISK        = "HALT_RUG_RISK"


# ---------------------------------------------------------------------------
# Estruturas de dados de microestrutura
# ---------------------------------------------------------------------------

@dataclass
class L2Snapshot:
    """Um snapshot do top-N do book."""
    bids: List[Tuple[float, float]]   # [(price, qty), ...]
    asks: List[Tuple[float, float]]
    ts: float = field(default_factory=time.time)


@dataclass
class AggrTrade:
    price:    float
    qty:      float
    is_buyer_maker: bool   # True → venda agressiva (seller hit bid)
    ts:       float = field(default_factory=time.time)


@dataclass
class MicrostructureSignal:
    """Output consolidado do Shadowglass para um tick."""
    ofi:             float = 0.0    # [-1, 1]
    tfi:             float = 0.0    # [-1, 1]
    ofi_tfi_div:     float = 0.0    # divergência absoluta
    cancel_velocity: float = 0.0    # [0, 1]
    book_depletion:  float = 0.0    # [0, 1] — lado mais fraco
    spoof_score:     float = 0.0    # [0, 1]
    halt:            HaltReason = HaltReason.OK
    ts:              float = field(default_factory=time.time)

    @property
    def is_clean(self) -> bool:
        return self.halt == HaltReason.OK


# ---------------------------------------------------------------------------
# Ring buffer simples (sem pandas, sem overhead)
# ---------------------------------------------------------------------------

class RingBuffer:
    """Buffer circular de tamanho fixo usando numpy."""

    def __init__(self, maxlen: int) -> None:
        self._buf: np.ndarray = np.zeros(maxlen, dtype=np.float64)
        self._maxlen = maxlen
        self._idx = 0
        self._full = False

    def append(self, value: float) -> None:
        self._buf[self._idx] = value
        self._idx = (self._idx + 1) % self._maxlen
        if self._idx == 0:
            self._full = True

    def get(self) -> np.ndarray:
        if self._full:
            return np.roll(self._buf, -self._idx)
        return self._buf[: self._idx]

    def __len__(self) -> int:
        return self._maxlen if self._full else self._idx


# ---------------------------------------------------------------------------
# Motor principal do Shadowglass
# ---------------------------------------------------------------------------

class Shadowglass:
    """
    Stateful: mantém histórico rolling de L2 e trades.
    Chamado a cada tick de L2 e a cada aggTrade.
    Thread-safe NÃO é garantido — use dentro de um único event loop asyncio.
    """

    def __init__(self) -> None:
        # OFI: delta bid_vol - delta ask_vol normalizado
        self._ofi_buf   = RingBuffer(cfg.OFI_WINDOW)
        self._prev_l2: Optional[L2Snapshot] = None

        # TFI: buy_vol - sell_vol normalizado por janela
        self._tfi_buy_buf  = RingBuffer(cfg.OFI_WINDOW)
        self._tfi_sell_buf = RingBuffer(cfg.OFI_WINDOW)

        # Cancel Velocity: proxy via delta de qty no book
        self._cancel_buf = RingBuffer(cfg.CANCEL_VELOCITY_WINDOW)

        # Spoof detection: histórico de volumes grandes por nível
        self._large_orders: Deque[Tuple[float, float, float]] = deque(maxlen=50)
        # (price, qty_original, ts_first_seen)

        # Snapshot corrente para referência
        self._last_signal = MicrostructureSignal()

    # ------------------------------------------------------------------
    # Entrada de dados
    # ------------------------------------------------------------------

    def on_l2(self, snap: L2Snapshot) -> MicrostructureSignal:
        """Processa um snapshot L2 e retorna o sinal atualizado."""
        ofi       = self._compute_ofi(snap)
        cancel_v  = self._compute_cancel_velocity(snap)
        depletion = self._compute_book_depletion(snap)
        spoof     = self._compute_spoof_score(snap)

        tfi = self._compute_tfi()

        div = abs(ofi - tfi)

        halt = self._classify_halt(ofi, tfi, div, cancel_v, depletion, spoof)

        self._prev_l2 = snap
        self._last_signal = MicrostructureSignal(
            ofi=ofi,
            tfi=tfi,
            ofi_tfi_div=div,
            cancel_velocity=cancel_v,
            book_depletion=depletion,
            spoof_score=spoof,
            halt=halt,
        )
        return self._last_signal

    def on_agg_trade(self, trade: AggrTrade) -> None:
        """Registra um aggTrade. Deve ser chamado antes de on_l2 no mesmo tick quando possível."""
        if trade.is_buyer_maker:
            # vendedor foi agressivo → pressão vendedora
            self._tfi_sell_buf.append(trade.qty)
            self._tfi_buy_buf.append(0.0)
        else:
            self._tfi_buy_buf.append(trade.qty)
            self._tfi_sell_buf.append(0.0)

    @property
    def last_signal(self) -> MicrostructureSignal:
        return self._last_signal

    # ------------------------------------------------------------------
    # Cálculos internos
    # ------------------------------------------------------------------

    def _compute_ofi(self, snap: L2Snapshot) -> float:
        """
        OFI = (Δbid_vol - Δask_vol) / (Δbid_vol + Δask_vol + ε)
        Resultado em [-1, 1]. Positivo → pressão compradora.
        """
        if self._prev_l2 is None:
            self._ofi_buf.append(0.0)
            return 0.0

        bid_vol_now  = sum(q for _, q in snap.bids[:cfg.BOOK_DEPLETION_DEPTH])
        bid_vol_prev = sum(q for _, q in self._prev_l2.bids[:cfg.BOOK_DEPLETION_DEPTH])
        ask_vol_now  = sum(q for _, q in snap.asks[:cfg.BOOK_DEPLETION_DEPTH])
        ask_vol_prev = sum(q for _, q in self._prev_l2.asks[:cfg.BOOK_DEPLETION_DEPTH])

        delta_bid = bid_vol_now - bid_vol_prev
        delta_ask = ask_vol_now - ask_vol_prev

        denom = abs(delta_bid) + abs(delta_ask) + 1e-9
        ofi_raw = (delta_bid - delta_ask) / denom
        ofi_clipped = float(np.clip(ofi_raw, -1.0, 1.0))

        self._ofi_buf.append(ofi_clipped)

        arr = self._ofi_buf.get()
        if len(arr) == 0:
            return ofi_clipped
        return float(np.mean(arr))   # smoothed OFI

    def _compute_tfi(self) -> float:
        """
        TFI = (buy_vol - sell_vol) / (buy_vol + sell_vol + ε)
        Resultado em [-1, 1].
        """
        buy_arr  = self._tfi_buy_buf.get()
        sell_arr = self._tfi_sell_buf.get()

        if len(buy_arr) == 0:
            return 0.0

        total_buy  = float(np.sum(buy_arr))
        total_sell = float(np.sum(sell_arr))
        denom = total_buy + total_sell + 1e-9
        return float(np.clip((total_buy - total_sell) / denom, -1.0, 1.0))

    def _compute_cancel_velocity(self, snap: L2Snapshot) -> float:
        """
        Proxy de cancel velocity via desaparecimento de volume no book.
        Quando um nível de preço some sem um trade correspondente, inferimos cancelamento.
        Resultado em [0, 1].
        """
        if self._prev_l2 is None:
            self._cancel_buf.append(0.0)
            return 0.0

        prev_bid_prices = {p for p, _ in self._prev_l2.bids}
        curr_bid_prices = {p for p, _ in snap.bids}
        prev_ask_prices = {p for p, _ in self._prev_l2.asks}
        curr_ask_prices = {p for p, _ in snap.asks}

        vanished_bids = len(prev_bid_prices - curr_bid_prices)
        vanished_asks = len(prev_ask_prices - curr_ask_prices)
        total_prev    = len(prev_bid_prices) + len(prev_ask_prices) + 1e-9

        cancel_rate = (vanished_bids + vanished_asks) / total_prev
        cancel_clipped = float(np.clip(cancel_rate, 0.0, 1.0))
        self._cancel_buf.append(cancel_clipped)

        arr = self._cancel_buf.get()
        return float(np.mean(arr)) if len(arr) > 0 else cancel_clipped

    def _compute_book_depletion(self, snap: L2Snapshot) -> float:
        """
        Mede quanto do volume inicial (primeiro nível) foi consumido.
        Compara com snapshot anterior normalizado.
        Resultado em [0, 1] — 1 = book completamente drenado de um lado.
        """
        if self._prev_l2 is None:
            return 0.0

        def total_vol(levels: List[Tuple[float, float]]) -> float:
            return sum(q for _, q in levels[:cfg.BOOK_DEPLETION_DEPTH]) + 1e-9

        bid_now  = total_vol(snap.bids)
        bid_prev = total_vol(self._prev_l2.bids)
        ask_now  = total_vol(snap.asks)
        ask_prev = total_vol(self._prev_l2.asks)

        bid_depletion = float(np.clip(1.0 - bid_now / bid_prev, 0.0, 1.0))
        ask_depletion = float(np.clip(1.0 - ask_now / ask_prev, 0.0, 1.0))

        return max(bid_depletion, ask_depletion)

    def _compute_spoof_score(self, snap: L2Snapshot) -> float:
        """
        Detecta ordens grandes que apareceram no snapshot anterior e sumiram agora.
        Se desaparecem mais rápido que SPOOF_EVAPORATION_WINDOW_MS e são grandes o
        suficiente → spoof score alto.
        Resultado em [0, 1].
        """
        now = time.time()
        evap_window = cfg.SPOOF_EVAPORATION_WINDOW_MS / 1000.0

        # Registra ordens grandes novas
        all_levels = snap.bids + snap.asks
        curr_prices = {p for p, _ in all_levels}
        for price, qty in all_levels:
            if qty >= cfg.SPOOF_MIN_SIZE_BTC:
                # Vê se já está rastreando
                known = any(abs(p - price) < 0.01 for p, _, _ in self._large_orders)
                if not known:
                    self._large_orders.append((price, qty, now))

        # Verifica evaporações
        evaporated = 0
        still_alive = []
        for price, orig_qty, first_seen in self._large_orders:
            age = now - first_seen
            if price in curr_prices:
                still_alive.append((price, orig_qty, first_seen))
            else:
                if age < evap_window:
                    evaporated += 1
                # Desapareceu lentamente → não conta

        self._large_orders.clear()
        self._large_orders.extend(still_alive)

        if len(self._large_orders) + evaporated == 0:
            return 0.0

        score = evaporated / (len(self._large_orders) + evaporated + 1e-9)
        return float(np.clip(score, 0.0, 1.0))

    def _classify_halt(
        self,
        ofi: float,
        tfi: float,
        div: float,
        cancel_v: float,
        depletion: float,
        spoof: float,
    ) -> HaltReason:
        if spoof >= cfg.SPOOF_EVAPORATION_THRESH:
            return HaltReason.SPOOF_DETECTED
        if div > cfg.OFI_DIVERGENCE_THRESH:
            return HaltReason.OFI_TFI_DIV
        if depletion > cfg.BOOK_DEPLETION_THRESH:
            return HaltReason.BOOK_DEPLETION
        if cancel_v > cfg.CANCEL_VELOCITY_THRESH:
            return HaltReason.CANCEL_VELOCITY
        return HaltReason.OK
