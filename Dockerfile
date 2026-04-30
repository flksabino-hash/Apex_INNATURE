# Dockerfile — Citadel APEX Oracle
# Deploy no Cloud Run: gcloud run deploy citadel-oracle --source .

FROM python:3.12-slim

WORKDIR /app

# Dependências primeiro (cache de layer)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Variáveis de ambiente obrigatórias no Cloud Run:
#   CITADEL_SECRET    — segredo compartilhado com o ADK
#   CLOUD_ORACLE_URL  — URL pública deste serviço (para auto-referência)

ENV PYTHONUNBUFFERED=1

EXPOSE 8001

CMD ["python", "main.py"]
