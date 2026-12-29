$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $projectRoot

Write-Host "=== Stopping containers ==="
docker compose stop

if ($LASTEXITCODE -ne 0) {
    Write-Host "docker compose stop failed." -ForegroundColor Red
    exit $LASTEXITCODE
}

Write-Host "=== Container status ==="
docker compose ps

Read-Host "Press Enter to close"