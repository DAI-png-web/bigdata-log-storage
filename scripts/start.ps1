$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $projectRoot

Write-Host "=== Starting containers ==="
docker compose up -d

if ($LASTEXITCODE -ne 0) {
    Write-Host "docker compose up failed. Check Docker Desktop." -ForegroundColor Red
    exit $LASTEXITCODE
}

Write-Host "=== Container status ==="
docker compose ps

Read-Host "Press Enter to close"