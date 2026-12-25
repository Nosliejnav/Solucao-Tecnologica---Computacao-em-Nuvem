FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8080 \
    DATA_DIR=/app/data \
    ALUNO_ID=aluno-7453 \
    DEVICE_ID=device-7453 \
    DLQ_QUEUE=dlq-7453 \
    TOPIC_NAME=telemetria-topic-7453 \
    APP_VERSION=7453-v1.0

WORKDIR /app

# Camada de dependências antes do código-fonte (otimiza cache de camadas)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Usuário não-root por menor privilégio
RUN useradd --create-home --shell /bin/bash appuser \
    && mkdir -p /app/data \
    && chown -R appuser:appuser /app

# Código-fonte da aplicação
COPY --chown=appuser:appuser pipeline_store.py app.py simulador_iot.py consumidor_idempotente.py ./

USER appuser

EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=3)" || exit 1

CMD ["sh", "-c", "gunicorn --bind 0.0.0.0:${PORT:-8080} --workers 2 --threads 4 --timeout 60 app:application"]
