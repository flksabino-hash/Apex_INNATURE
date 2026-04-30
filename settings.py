"""config/settings.py

Central configuration. Tudo que pode variar entre ambientes fica aqui.
Nunca espalhe constantes mágicas pelo código.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


# ---------------------------------------------------------------------------
# Trading mode
# ---------------------------------------------------------------------------

PAPER_TRADING: bool = True  # Mude para False SOMENTE com testes sólidos em testnet.

# ---------------------------------------------------------------------------
# Exchange WebSocket URLs
# ---------------------------------------------------------------------------

BINANCE_WS_URL = "wss://fstream.binance.com/ws/btcusdt@bookTicker"
BINANCE_AGTRADE_WS_URL = "wss://fstream.binance.com/ws/btcusdt@aggTrade"
# depth5@100ms: 5 níveis bid/ask a cada 100ms — fonte primária do Shadowglass
BINANCE_DEPTH5_WS_URL = "wss://fstream.binance.com/ws/btcusdt@depth5@100ms"
BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/linear"
BYBIT_SUBSCRIBE = {"op": "subscribe", "args": ["orderbook.1.BTCUSDT"]}
# Bybit depth real (50 níveis, usado só pelo Shadowglass, não pelo bookTicker)
BYBIT_DEPTH_SUBSCRIBE = {"op": "subscribe", "args": ["orderbook.50.BTCUSDT"]}

# Para Binance Testnet (paper trading):
BINANCE_TESTNET_REST = "https://testnet.binancefuture.com"
BINANCE_TESTNET_WS = "wss://stream.binancefuture.com/ws/btcusdt@bookTicker"

# ---------------------------------------------------------------------------
# Fees (taker, worst case)
# ---------------------------------------------------------------------------

FEE_BINANCE_TAKER = 0.00040   # 0.04%
FEE_BYBIT_TAKER   = 0.00055   # 0.055%
TOTAL_ROUND_TRIP_FEE = FEE_BINANCE_TAKER + FEE_BYBIT_TAKER

# ---------------------------------------------------------------------------
# Arbitrage engine
# ---------------------------------------------------------------------------

MIN_NET_EDGE         = 0.00012   # 1.2 bps mínimo após fees
MAX_DATA_AGE_S       = 0.40      # dados mais velhos que isso são lixo
SIMULATED_LATENCY_S  = 0.12      # latência round-trip simulada (ajuste medindo o real)
MIN_SIGNAL_COOLDOWN_S = 0.50     # evita spam de sinal no mesmo tick

# ---------------------------------------------------------------------------
# Microstructure (Shadowglass)
# ---------------------------------------------------------------------------

# Order Flow Imbalance
OFI_WINDOW          = 20        # ticks de L2 para calcular OFI rolling
OFI_DIVERGENCE_THRESH = 0.45    # |OFI - TFI| > threshold → alerta de divergência

# Cancel Velocity
CANCEL_VELOCITY_WINDOW = 10     # ticks para calcular velocidade de cancelamento
CANCEL_VELOCITY_THRESH  = 0.65  # > 65% de ordens canceladas → suspeito

# Book Depletion
BOOK_DEPLETION_DEPTH   = 5      # primeiros N níveis do book
BOOK_DEPLETION_THRESH  = 0.55   # 55% de depleção em um lado → spoof potencial

# Spoof Detection
SPOOF_EVAPORATION_WINDOW_MS = 200   # janela de detecção de evaporação (ms)
SPOOF_MIN_SIZE_BTC          = 1.0   # tamanho mínimo de ordem suspeita (BTC)
SPOOF_EVAPORATION_THRESH    = 0.75  # % do volume que some em <200ms

# ---------------------------------------------------------------------------
# Risk Engine
# ---------------------------------------------------------------------------

MAX_RISK_PER_TRADE_PCT = 0.01    # máximo 1% da banca por trade
ATR_STOP_MULTIPLIER    = 1.5     # stop = ATR * multiplier
MAX_DRAWDOWN_PCT       = 0.04    # kill switch ao bater 4% de drawdown
MAX_POSITION_BTC       = 0.05    # teto de posição em BTC
MIN_FUNDING_RATE       = -0.0005 # não entra se funding muito negativo
FUNDING_CHECK_ENABLED  = True

# ---------------------------------------------------------------------------
# Oracle API (FastAPI local)
# ---------------------------------------------------------------------------

ORACLE_HOST = "0.0.0.0"
ORACLE_PORT = 8001
ORACLE_SECRET = os.getenv("CITADEL_SECRET", "change-me-in-production")

# ---------------------------------------------------------------------------
# Cloud / ADK
# ---------------------------------------------------------------------------

CLOUD_REGIME_POLL_S    = 60.0
CLOUD_ORACLE_URL       = os.getenv("CLOUD_ORACLE_URL", "")   # URL do Cloud Run
VERTEX_PROJECT         = os.getenv("VERTEX_PROJECT", "")
VERTEX_LOCATION        = os.getenv("VERTEX_LOCATION", "us-central1")

# ---------------------------------------------------------------------------
# Logging / Metrics
# ---------------------------------------------------------------------------

LOG_LEVEL     = "INFO"
METRICS_WINDOW = 100   # últimos N trades para calcular winrate / profit factor
