#!/usr/bin/env bash
set -euo pipefail

TAG="${1:-v5.0.0}"
REGISTRY="ghcr.io/<your-username>" # Or your Docker Hub username / local Harbor IP

BACKEND_IMAGE="${REGISTRY}/backend:${TAG}"
FRONTEND_IMAGE="${REGISTRY}/frontend:${TAG}"

echo "=== 1. Building Backend (${BACKEND_IMAGE}) ==="
docker build -t "${BACKEND_IMAGE}" ./backend

echo -e "\n=== 2. Building Frontend (${FRONTEND_IMAGE}) ==="
docker build -t "${FRONTEND_IMAGE}" ./frontend

echo -e "\n=== 3. Pushing Backend (${BACKEND_IMAGE}) ==="
docker push "${BACKEND_IMAGE}"

echo -e "\n=== 4. Pushing Frontend (${FRONTEND_IMAGE}) ==="
docker push "${FRONTEND_IMAGE}"

echo -e "\nAll images built and pushed successfully for tag: ${TAG}"