"""agents/adk_parallel_agent_example.py

Exemplo de como o Google ADK ParallelAgent consulta o oráculo local.

Este arquivo roda na NUVEM (Cloud Run / Vertex AI Agent Engine).
Não tem WebSocket, não tem hot path. Só decisão de alto nível.

Arquitetura:
  ParallelAgent
  ├── OracleReaderAgent    → lê /microstructure e /metrics do oráculo local
  ├── SentimentAgent       → analisa notícias / funding / fear & greed (via Gemini)
  ├── RiskAnalystAgent     → decide regime (allow/halt) baseado nos dados
  └── MetaDecisionAgent    → consolida e escreve /regime ou /halt no oráculo

O oráculo local lê o resultado via endpoint /regime.
O hot path local nunca espera — consulta é assíncrona e periódica.

Dependências (cloud):
  pip install google-adk google-cloud-aiplatform aiohttp
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any, Dict

import aiohttp

# Importações do Google ADK (disponíveis no Cloud Run)
# from google.adk.agents import ParallelAgent, SequentialAgent, LlmAgent
# from google.adk.runners import Runner
# from google.genai import types as genai_types

ORACLE_BASE_URL = os.getenv("CITADEL_ORACLE_URL", "http://localhost:8001")
ORACLE_SECRET   = os.getenv("CITADEL_SECRET", "change-me-in-production")

HEADERS = {"X-Citadel-Secret": ORACLE_SECRET, "Content-Type": "application/json"}


# ---------------------------------------------------------------------------
# Funções de acesso ao oráculo (usadas como tools nos agentes)
# ---------------------------------------------------------------------------

async def get_microstructure() -> Dict[str, Any]:
    """Lê o estado atual de microestrutura do motor local."""
    async with aiohttp.ClientSession() as session:
        async with session.get(
            f"{ORACLE_BASE_URL}/microstructure", headers=HEADERS, timeout=aiohttp.ClientTimeout(total=5)
        ) as resp:
            resp.raise_for_status()
            return await resp.json()


async def get_metrics() -> Dict[str, Any]:
    """Lê as métricas de performance do motor local."""
    async with aiohttp.ClientSession() as session:
        async with session.get(
            f"{ORACLE_BASE_URL}/metrics", headers=HEADERS, timeout=aiohttp.ClientTimeout(total=5)
        ) as resp:
            resp.raise_for_status()
            return await resp.json()


async def update_regime(allow_trading: bool, strategy: str, reason: str) -> None:
    """Envia decisão de regime ao motor local."""
    payload = {
        "allow_trading": allow_trading,
        "strategy": strategy,
        "reason": reason,
    }
    async with aiohttp.ClientSession() as session:
        async with session.post(
            f"{ORACLE_BASE_URL}/regime",
            headers=HEADERS,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            resp.raise_for_status()


async def trigger_halt(reason: str) -> None:
    """Aciona kill switch remoto."""
    async with aiohttp.ClientSession() as session:
        async with session.post(
            f"{ORACLE_BASE_URL}/halt",
            headers=HEADERS,
            json={"reason": reason},
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            resp.raise_for_status()


# ---------------------------------------------------------------------------
# Lógica de decisão do agente (sem LLM para decisões críticas de risco)
# ---------------------------------------------------------------------------
# Regra importante: LLM é bom para análise qualitativa (sentimento, news).
# Para drawdown e microestrutura, use lógica determinística.
# ---------------------------------------------------------------------------

async def cloud_decision_loop(interval_s: float = 60.0) -> None:
    """
    Loop de decisão de alto nível. Roda no Cloud Run.
    A cada `interval_s`:
      1. Lê microestrutura e métricas.
      2. Aplica regras determinísticas de regime.
      3. (Opcional) Chama Gemini para análise de sentimento.
      4. Escreve decisão no oráculo local.
    """
    print(f"[ADK] Cloud decision loop iniciado | oracle={ORACLE_BASE_URL}")

    while True:
        try:
            micro, metrics = await asyncio.gather(get_microstructure(), get_metrics())

            # --- Regras determinísticas (não precisa de LLM) ---
            dd_pct = metrics.get("max_drawdown_pct", 0.0)
            halted = metrics.get("global_halt", False)

            if halted:
                print(f"[ADK] Motor local já em halt: {metrics.get('halt_reason')}")
                await asyncio.sleep(interval_s)
                continue

            if dd_pct >= 0.03:
                # Drawdown ≥ 3% → cloud reforça o halt
                await trigger_halt(f"CLOUD_DD_GATE: drawdown={dd_pct:.1%}")
                print(f"[ADK] Halt acionado remotamente: DD={dd_pct:.1%}")
                await asyncio.sleep(interval_s)
                continue

            if not micro.get("is_clean", True):
                await update_regime(
                    allow_trading=False,
                    strategy="PAUSED",
                    reason=f"MICRO_ALERT: {micro.get('halt')}",
                )
                print(f"[ADK] Trading pausado: sinal de microestrutura sujo")
                await asyncio.sleep(interval_s)
                continue

            # Tudo OK → permite trading
            await update_regime(
                allow_trading=True,
                strategy="PAPER",   # mude para LIVE quando pronto
                reason="CLOUD_OK",
            )
            print(
                f"[ADK] Regime OK | winrate={metrics.get('winrate', 0):.1%} | "
                f"PF={metrics.get('profit_factor', 0):.2f} | "
                f"DD={dd_pct:.1%}"
            )

        except Exception as exc:
            print(f"[ADK] Erro no loop de decisão: {exc}")

        await asyncio.sleep(interval_s)


# ---------------------------------------------------------------------------
# Esqueleto do ParallelAgent com Google ADK
# (descomente quando tiver google-adk instalado no cloud)
# ---------------------------------------------------------------------------

"""
from google.adk.agents import LlmAgent, ParallelAgent, SequentialAgent
from google.adk.runners import Runner
from google.adk.sessions import InMemorySessionService
import google.genai.types as genai_types

MODEL = "gemini-2.0-flash"

oracle_reader = LlmAgent(
    name="OracleReader",
    model=MODEL,
    instruction=(
        "Você é o OracleReader. Chame get_microstructure() e get_metrics(). "
        "Retorne um JSON com os dados coletados."
    ),
    tools=[get_microstructure, get_metrics],
)

sentiment_analyst = LlmAgent(
    name="SentimentAnalyst",
    model=MODEL,
    instruction=(
        "Você é o SentimentAnalyst. Analise o sentimento atual do mercado de cripto "
        "baseado em notícias recentes. Retorne: bullish, bearish ou neutro com confiança."
    ),
    tools=[],   # adicione web_search aqui se quiser
)

parallel_read = ParallelAgent(
    name="ParallelRead",
    sub_agents=[oracle_reader, sentiment_analyst],
)

risk_decision = LlmAgent(
    name="RiskDecision",
    model=MODEL,
    instruction=(
        "Baseado nos dados do OracleReader e SentimentAnalyst: "
        "1. Se drawdown > 3% ou halt=True → chame trigger_halt. "
        "2. Se microestrutura suja → chame update_regime(allow=False). "
        "3. Senão → chame update_regime(allow=True). "
        "Seja determinístico. Não invente dados."
    ),
    tools=[update_regime, trigger_halt],
)

root_agent = SequentialAgent(
    name="CitadelCloud",
    sub_agents=[parallel_read, risk_decision],
)

runner = Runner(
    agent=root_agent,
    app_name="citadel_cloud",
    session_service=InMemorySessionService(),
)
"""


if __name__ == "__main__":
    asyncio.run(cloud_decision_loop())
