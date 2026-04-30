"""main.py

Ponto de entrada do Citadel APEX.

Sobe:
  1. FastAPI oracle (uvicorn, porta 8001) — em thread separada.
  2. Hot path asyncio: workers de WS + executor FIFO + poller de regime cloud.

Como rodar:
  python main.py

Para Cloud Run:
  Dockerfile abaixo basta. O oracle já escuta em 0.0.0.0:8001.
"""

from __future__ import annotations

import asyncio
import logging
import threading

import uvicorn

from config import settings as cfg
from core.citadel_apex_core import (
    CitadelApexCore,
    MarketRegime,
    binance_aggtrade_worker,
    binance_bookticker_worker,
    bybit_orderbook_worker,
    resilient,
)
from core.depth_workers import binance_depth5_worker, bybit_depth50_worker
from execution.executor import fifo_paper_executor, live_executor
from microstructure.shadowglass import Shadowglass
from risk.risk_engine import RiskEngine
from agents.oracle_api import init_oracle, oracle_app

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=cfg.LOG_LEVEL,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("citadel.main")


# ---------------------------------------------------------------------------
# Cloud regime poller
# ---------------------------------------------------------------------------

async def cloud_regime_poller(regime: MarketRegime, risk: RiskEngine) -> None:
    """
    Stub local que simula o que o ADK cloud faria.
    Em produção: substitua por aiohttp chamando CLOUD_ORACLE_URL.
    """
    import time
    while True:
        try:
            # Placeholder: em produção chame o Cloud Run aqui
            regime.allow_trading = not risk.is_halted
            regime.updated_ts = time.time()
        except Exception as exc:
            log.exception("[CLOUD_POLLER] erro: %s", exc)
        await asyncio.sleep(cfg.CLOUD_REGIME_POLL_S)


# ---------------------------------------------------------------------------
# Oracle em thread separada (não bloqueia o event loop principal)
# ---------------------------------------------------------------------------

def _start_oracle() -> None:
    uvicorn.run(
        oracle_app,
        host=cfg.ORACLE_HOST,
        port=cfg.ORACLE_PORT,
        log_level="warning",   # não polui o log do hot path
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    log.info("=" * 60)
    log.info("Citadel APEX iniciando | paper=%s", cfg.PAPER_TRADING)
    log.info("=" * 60)

    # Componentes core
    shadowglass  = Shadowglass()
    risk_engine  = RiskEngine(initial_equity_usd=10_000.0)  # ajuste para sua banca real
    regime       = MarketRegime()
    signal_queue: asyncio.Queue = asyncio.Queue(maxsize=500)

    core = CitadelApexCore(
        risk_engine=risk_engine,
        shadowglass=shadowglass,
        regime=regime,
        signal_queue=signal_queue,
    )

    # Injeta referências no oracle
    init_oracle(core=core, risk=risk_engine, regime=regime)

    # Sobe FastAPI em thread daemon
    oracle_thread = threading.Thread(target=_start_oracle, daemon=True)
    oracle_thread.start()
    log.info("[ORACLE] FastAPI oráculo em http://localhost:%d", cfg.ORACLE_PORT)

    # Escolhe executor
    executor_fn = fifo_paper_executor if cfg.PAPER_TRADING else live_executor

    # Tasks do event loop principal
    tasks = [
        # Hot path de arbitragem (bookTicker = top-of-book, latência mínima)
        resilient("binance_book",  binance_bookticker_worker, core),
        resilient("binance_trade", binance_aggtrade_worker,   core),
        resilient("bybit_book",    bybit_orderbook_worker,    core),
        # Depth real → alimenta Shadowglass (OFI, Depletion, Spoof)
        # Separado do hot path para não adicionar latência à arbitragem
        resilient("binance_depth5",  binance_depth5_worker,  core),
        resilient("bybit_depth50",   bybit_depth50_worker,   core),
        # Execução e controle
        resilient("executor",      executor_fn,               core, risk_engine, signal_queue),
        resilient("cloud_poller",  cloud_regime_poller,       regime, risk_engine),
    ]

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        log.info("Shutdown solicitado.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Encerrado pelo usuário.")
