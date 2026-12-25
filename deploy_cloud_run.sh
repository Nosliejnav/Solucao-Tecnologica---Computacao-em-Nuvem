#!/usr/bin/env bash
# Script de publicação no Google Artifact Registry e Google Cloud Run (7453)
# Uso:
#   export GCP_PROJECT_ID="seu-projeto-gcp"
#   export GCP_REGION="us-central1"
#   ./deploy_cloud_run.sh

set -euo pipefail

PROJECT_ID="${GCP_PROJECT_ID:?Defina GCP_PROJECT_ID com o ID do seu projeto no Google Cloud}"
REGION="${GCP_REGION:-us-central1}"
REPO="nuvem-7453"
SERVICE="api-7453"
IMAGE_TAG="7453-v1.0"
IMAGE_URI="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO}/minha-app-cloud:${IMAGE_TAG}"

echo "==> [1/4] Garantindo repositório no Artifact Registry..."
gcloud artifacts repositories describe "${REPO}" \
  --location="${REGION}" \
  --project="${PROJECT_ID}" >/dev/null 2>&1 || \
gcloud artifacts repositories create "${REPO}" \
  --repository-format=docker \
  --location="${REGION}" \
  --description="Imagens Docker do Projeto Integrador 7453" \
  --project="${PROJECT_ID}"

echo "==> [2/4] Configurando autenticação Docker no Artifact Registry..."
gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

echo "==> [3/4] Build e push da imagem versionada (${IMAGE_URI})..."
docker build -t "minha-app-cloud:${IMAGE_TAG}" -t "${IMAGE_URI}" .
docker push "${IMAGE_URI}"

echo "==> [4/4] Deploy no Cloud Run (scale-to-zero, acesso público HTTPS)..."
gcloud run deploy "${SERVICE}" \
  --image="${IMAGE_URI}" \
  --region="${REGION}" \
  --project="${PROJECT_ID}" \
  --platform=managed \
  --allow-unauthenticated \
  --port=8080 \
  --min-instances=0 \
  --max-instances=5 \
  --memory=256Mi \
  --cpu=1 \
  --set-env-vars="ALUNO_ID=aluno-7453,DEVICE_ID=device-7453,DLQ_QUEUE=dlq-7453,TOPIC_NAME=telemetria-topic-7453,APP_VERSION=7453-v1.0,DATA_DIR=/tmp/data"

echo ""
echo "==> Deploy concluído! URL pública:"
gcloud run services describe "${SERVICE}" \
  --region="${REGION}" \
  --project="${PROJECT_ID}" \
  --format="value(status.url)"
