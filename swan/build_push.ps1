param (
    [string]$Tag = "v5.0.0",
    [string]$Registry = "ghcr.io/<your-username>" # Or your Docker Hub username / local Harbor IP
)

$ErrorActionPreference = "Stop"

$BackendImage = "$Registry/backend:$Tag"
$FrontendImage = "$Registry/frontend:$Tag"

Write-Host "=== 1. Building Backend ($BackendImage) ===" -ForegroundColor Cyan
docker build -t $BackendImage ./backend

Write-Host "`n=== 2. Building Frontend ($FrontendImage) ===" -ForegroundColor Cyan
docker build -t $FrontendImage ./frontend

Write-Host "`n=== 3. Pushing Backend ($BackendImage) ===" -ForegroundColor Green
docker push $BackendImage

Write-Host "`n=== 4. Pushing Frontend ($FrontendImage) ===" -ForegroundColor Green
docker push $FrontendImage

Write-Host "`nAll images built and pushed successfully for tag: $Tag" -ForegroundColor Yellow