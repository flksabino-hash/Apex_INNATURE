# Citadel APEX

Motor de arbitragem cross-exchange (Binance × Bybit) com camada de microestrutura integrada.

## Estrutura

```
citadel/
├── config/
│   └── settings.py          # Toda configuração em um lugar
├── core/
│   └── citadel_apex_core.py # Hot path: arbitragem + orquestração de workers WS
├── microstructure/
│   └── shadowglass.py       # OFI, TFI, Cancel Velocity, Book Depletion, Spoof
├── risk/
│   └── risk_engine.py       # Validação de tamanho, kill switch, métricas
├── execution/
│   └── executor.py          # FIFO executor (paper) + stub live
├── agents/
│   ├── oracle_api.py        # FastAPI — expõe estado para o ADK cloud
│   └── adk_parallel_agent_example.py  # Exemplo de ParallelAgent Google ADK
├── main.py                  # Entry point
├── requirements.txt
└── Dockerfile
```

## Rodando localmente

```bash
# 1. Ambiente
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. Configuração mínima
export CITADEL_SECRET="troca-isso"

# 3. Rodar (paper trading por padrão)
python main.py
```

O oracle FastAPI sobe em `http://localhost:8001`.

## Endpoints do Oracle

```
GET  /health               → status
GET  /microstructure       → OFI, TFI, spoof score, halt reason
GET  /metrics              → winrate, profit factor, drawdown, equity
POST /regime               → cloud atualiza regime de trading
POST /halt                 → kill switch remoto
POST /resume               → retoma após halt manual
```

Todos os endpoints (exceto `/health`) exigem o header `X-Citadel-Secret`.

## Conectando ao Google ADK

O `ParallelAgent` no Cloud Run chama o oracle a cada 60s via HTTP.
Ver `agents/adk_parallel_agent_example.py` para o esqueleto completo.

```python
# Exemplo simples de chamada do agente cloud:
micro = await get_microstructure()  # lê /microstructure
if not micro["is_clean"]:
    await update_regime(allow_trading=False, reason=micro["halt"])
```

## Deploy no Cloud Run

```bash
# Build e deploy
gcloud run deploy citadel-oracle \
  --source . \
  --region us-central1 \
  --set-env-vars CITADEL_SECRET=seu-secret \
  --allow-unauthenticated  # ou configure IAM

# Depois, exponha a URL ao ADK:
export CITADEL_ORACLE_URL="https://citadel-oracle-xxx.run.app"
```

## Antes de ir ao ar (live)

- [ ] Testnet validado por ≥ 1 semana com paper trading
- [ ] Winrate > 55% e profit factor > 1.5 no paper
- [ ] Max drawdown no paper < 2%
- [ ] API keys em Secret Manager (nunca no código)
- [ ] Implementar `live_executor` em `execution/executor.py`
- [ ] Reconciliação de posição periódica
- [ ] Alertas de drawdown no Telegram / Discord

## Parâmetros críticos para ajustar

| Parâmetro | Padrão | Ajuste quando |
|-----------|--------|---------------|
| `MIN_NET_EDGE` | 1.2 bps | Edge médio observado no paper < 0.5 bps → aumenta |
| `SIMULATED_LATENCY_S` | 0.12s | Mede RTT real com `ping` à exchange |
| `MAX_DRAWDOWN_PCT` | 4% | Capital menor → use 2-3% |
| `OFI_DIVERGENCE_THRESH` | 0.45 | Muitos halts falsos → aumenta; poucos → diminui |
| `SPOOF_MIN_SIZE_BTC` | 1.0 | Ajuste ao tamanho médio de ordens suspeitas que você observar |
