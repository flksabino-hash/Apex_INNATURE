"""agents/oracle_api.py

Oracle FastAPI — expõe o estado de microestrutura e risco para o cérebro na nuvem.

O Google ADK (ParallelAgent) chama este endpoint via HTTP.
O hot path local nunca espera a resposta — ele apenas expõe o estado atual.

Endpoints:
  GET  /health          → liveness/readiness
  GET  /microstructure  → último sinal Shadowglass
  GET  /metrics         → performance metrics (winrate, PF, etc.)
  POST /regime          → cloud atualiza o regime (allow_trading, etc.)
  POST /halt            → kill switch remoto
  POST /resume          → resume após halt manual

Segurança mínima:
  Header X-Citadel-Secret deve bater com ORACLE_SECRET.
  Para produção: mTLS + VPC. Não exponha isso à internet aberta.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Dict

from fastapi import Depends, FastAPI, Header, HTTPException, status
from pydantic import BaseModel

from config import settings as cfg

log = logging.getLogger("citadel.oracle")

# ---------------------------------------------------------------------------
# App FastAPI — instanciado aqui, montado em main.py
# ---------------------------------------------------------------------------

oracle_app = FastAPI(title="Citadel Oracle", version="2026.1")

# Referências injetadas por main.py após inicialização
_core   = None   # CitadelApexCore
_risk   = None   # RiskEngine
_regime = None   # MarketRegime


def init_oracle(core, risk, regime) -> None:
    """Chame isso em main.py antes de subir o uvicorn."""
    global _core, _risk, _regime
    _core   = core
    _risk   = risk
    _regime = regime


# ---------------------------------------------------------------------------
# Auth mínima
# ---------------------------------------------------------------------------

def _auth(x_citadel_secret: str = Header(default="")) -> None:
    if x_citadel_secret != cfg.ORACLE_SECRET:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Forbidden")


# ---------------------------------------------------------------------------
# Schemas de request/response
# ---------------------------------------------------------------------------

class RegimeUpdate(BaseModel):
    allow_trading: bool
    max_size_btc:  float = cfg.MAX_POSITION_BTC
    strategy:      str   = "PAPER"
    reason:        str   = ""


class HaltRequest(BaseModel):
    reason: str


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@oracle_app.get("/health")
async def health() -> Dict[str, Any]:
    return {"status": "ok", "ts": time.time(), "paper": cfg.PAPER_TRADING}


@oracle_app.get("/microstructure", dependencies=[Depends(_auth)])
async def get_microstructure() -> Dict[str, Any]:
    if _core is None:
        raise HTTPException(503, "Core não inicializado")

    m = _core.last_micro
    return {
        "ofi":             round(m.ofi, 4),
        "tfi":             round(m.tfi, 4),
        "ofi_tfi_div":     round(m.ofi_tfi_div, 4),
        "cancel_velocity": round(m.cancel_velocity, 4),
        "book_depletion":  round(m.book_depletion, 4),
        "spoof_score":     round(m.spoof_score, 4),
        "halt":            m.halt.value,
        "is_clean":        m.is_clean,
        "ts":              m.ts,
    }


@oracle_app.get("/metrics", dependencies=[Depends(_auth)])
async def get_metrics() -> Dict[str, Any]:
    if _risk is None:
        raise HTTPException(503, "Risk engine não inicializado")
    return {
        **_risk.metrics.to_dict(),
        "global_halt":  _risk.is_halted,
        "halt_reason":  _risk.halt_reason,
    }


@oracle_app.post("/regime", dependencies=[Depends(_auth)])
async def update_regime(body: RegimeUpdate) -> Dict[str, str]:
    if _regime is None:
        raise HTTPException(503, "Regime não inicializado")

    _regime.allow_trading = body.allow_trading
    _regime.max_size_btc  = body.max_size_btc
    _regime.strategy      = body.strategy
    _regime.reason        = body.reason
    _regime.updated_ts    = time.time()

    log.info(
        "[REGIME] atualizado pelo cloud | allow=%s | strategy=%s | reason=%s",
        body.allow_trading, body.strategy, body.reason,
    )
    return {"status": "ok"}


@oracle_app.post("/halt", dependencies=[Depends(_auth)])
async def remote_halt(body: HaltRequest) -> Dict[str, str]:
    if _risk is None:
        raise HTTPException(503, "Risk engine não inicializado")
    _risk.force_halt(body.reason)
    log.warning("[HALT] kill switch acionado remotamente: %s", body.reason)
    return {"status": "halted", "reason": body.reason}


@oracle_app.post("/resume", dependencies=[Depends(_auth)])
async def remote_resume() -> Dict[str, str]:
    if _risk is None:
        raise HTTPException(503, "Risk engine não inicializado")
    _risk.resume()
    log.info("[RESUME] trading resumido por comando remoto")
    return {"status": "resumed"}
