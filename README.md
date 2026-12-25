# Projeto Integrador — Solução Tecnológica em Nuvem (`7453`)

Solução ponta a ponta de IoT com arquitetura em nuvem, API REST stateless, containerização segura, pipeline CI/CD no GitHub Actions, processamento idempotente com Dead Letter Queue (`dlq-7453`) e publicação pronta para Google Cloud Run (scale-to-zero).

> **Identificador de autenticidade:** `7453` (somente os 4 últimos dígitos; nenhum dado pessoal ou credencial real é armazenado neste repositório).

---

## 📌 O que este projeto faz? 

Imagine milhares de sensores e veículos conectados enviando informações a cada segundo para a internet. Como processar tudo isso sem travar o sistema, sem perder dados e sem contar informações repetidas

---

## Visão Geral da Arquitetura

```text
Simulador IoT (device-7453)
        │
        ▼
Tópico Pub/Sub (telemetria-topic-7453)
        │
        ▼
Consumidor Idempotente (ACK só após processar)
  ├── Inválidos (ex.: temperatura_c = null) ──► DLQ (dlq-7453) + ACK
  ├── Duplicados (mesmo event_id)           ──► Ignorados sem reescrita + ACK
  └── Válidos                               ──► Camada Bronze (JSONL imutável)
                                                + Silver/Gold (SQLite WAL) + ACK
                                                      │
                                                      ▼
                                  API REST Stateless (WSGI / Gunicorn — api-7453)
                                  Cloud Run (HTTPS, scale-to-zero)
                                                      │
                                                      ▼
                                  GET /health | POST /telemetria | GET /resumo | GET /dlq
```

---

## Identificadores Padronizados

| Recurso | Valor |
| --- | --- |
| Identificador (4 dígitos) | `7453` |
| `aluno_id` | `aluno-7453` |
| Imagem Docker versionada (sem `:latest`) | `minha-app-cloud:7453-v1.0` |
| Serviço / Contêiner da API | `api-7453` |
| Dispositivo IoT simulado | `device-7453` |
| Tópico Pub/Sub simulado | `telemetria-topic-7453` |
| Fila Dead Letter (DLQ) | `dlq-7453` |
| Usuário não-root do contêiner | `appuser` |

---

## Estrutura do Repositório

```text
.
├── .github/workflows/ci.yml      # CI/CD: segurança, pytest, Docker build/history/whoami e Compose
├── app.py                        # API REST stateless WSGI (Gunicorn em produção)
├── pipeline_store.py             # Validação, idempotência atômica, Bronze/Silver/Gold e DLQ
├── simulador_iot.py              # Simulador IoT (4 válidos + 1 duplicado + 1 inválido)
├── consumidor_idempotente.py     # Consumidor idempotente com ACK tardio e isolamento DLQ
├── test_app.py                   # Testes automatizados (compatível com pytest e unittest)
├── requirements.txt              # Dependências pinadas (gunicorn, pytest)
├── Dockerfile                    # python:3.11-slim, cache de camadas, usuário não-root appuser
├── .dockerignore                 # Exclusões do contexto de build Docker
├── .gitignore                    # Exclusões de .env, credenciais, bancos e logs
├── .env.example                  # Exemplo seguro sem segredos
├── docker-compose.yml            # Orquestração local (api-7453, simulador-7453, consumidor-7453)
├── deploy_cloud_run.sh           # Publicação no Artifact Registry e Google Cloud Run
└── docs/
    ├── evidencias/               # Saídas reais coletadas (curl -v, logs do pipeline, CI)
    └── relatorio_arquitetura_7453.pdf
```

---

## Endpoints da API (`api-7453`)

| Método | Rota | Status HTTP | Descrição |
| --- | --- | --- | --- |
| `GET` | `/` | `200` | Metadados do serviço e lista de endpoints |
| `GET` | `/health` | `200` | Healthcheck stateless (`{"status": "healthy", "aluno_id": "aluno-7453"}`) |
| `POST` | `/telemetria` | `201` / `200` / `400` | `201` novo evento válido, `200` duplicado ignorado, `400` inválido (isolado na `dlq-7453`) |
| `GET` | `/resumo` | `200` | Resumo Gold consolidado (válidos, duplicados ignorados, inválidos na DLQ, médias) |
| `GET` | `/dlq` | `200` | Lista detalhada dos eventos isolados na `dlq-7453` |

---

## Execução Local (Python)

```bash
# 1. Executar testes automatizados
python3 -m unittest test_app.py -v
# ou com pytest:
pytest -v

# 2. Executar o pipeline IoT (simulador + consumidor idempotente)
python3 simulador_iot.py --mode pubsub
python3 consumidor_idempotente.py

# 3. Subir a API REST localmente
python3 app.py

# 4. Validar endpoints
curl -v http://127.0.0.1:8080/health
curl -v -X POST http://127.0.0.1:8080/telemetria \
  -H "Content-Type: application/json" \
  -d '{"event_id":"evt-7453-curl-bad","device_id":"device-7453","timestamp":"2026-12-25T12:40:00Z","temperatura_c":null}'
curl -v http://127.0.0.1:8080/resumo
```

---

## Execução com Docker e Docker Compose

```bash
# Build da imagem versionada (sem tag :latest)
docker build -t minha-app-cloud:7453-v1.0 .

# Inspecionar camadas (cache otimizado)
docker history minha-app-cloud:7453-v1.0

# Subir API + Simulador + Consumidor via Compose
docker compose up -d --build api-7453
docker compose run --rm simulador-7453
docker compose run --rm consumidor-7453 python consumidor_idempotente.py

# Comprovar execução sem privilégios root
docker exec api-7453 whoami
# Saída esperada: appuser

# Encerrar ambiente
docker compose down -v
```

---

## Publicação no Google Cloud (Artifact Registry + Cloud Run)

O script [`deploy_cloud_run.sh`](./deploy_cloud_run.sh) automatiza o build, push da imagem `minha-app-cloud:7453-v1.0` e deploy público com `scale-to-zero` (`--min-instances=0`):

```bash
gcloud auth login
export GCP_PROJECT_ID="SEU_PROJETO_GCP"
export GCP_REGION="us-central1"
./deploy_cloud_run.sh
```

> **Nota de transparência:** A verificação de CI/CD, build Docker, `docker history`, `docker exec api-7453 whoami` e Compose é executada automaticamente no runner `ubuntu-latest` do GitHub Actions a cada push. A publicação no Google Cloud Run depende das credenciais/projeto GCP do autor via `deploy_cloud_run.sh`.

---

## CI Pipeline

execução do GitHub Actions com falha e depois verde;

![execução do GitHub Actions com falha e depois verde;](docs/evidencias/github_actions_red_green.png)

---

## Segurança e Boas Práticas

- Zero credenciais, chaves ou arquivos `.env` no repositório (verificado automaticamente no CI).
- Contêiner executado com usuário não-root (`appuser`) sobre `python:3.11-slim`.
- Pseudonimização (`device_hash` SHA-256 truncado) e dados 100% sintéticos (conformidade LGPD).
- API stateless escalável horizontalmente; idempotência garantida por `PRIMARY KEY (event_id)`.




