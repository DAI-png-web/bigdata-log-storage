$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $projectRoot

Write-Host "=== 1. Container status ==="
docker compose ps

Write-Host ""
Write-Host "=== 2. MinIO health ==="
try {
    $minioResponse = Invoke-WebRequest `
        -Uri "http://localhost:9000/minio/health/live" `
        -UseBasicParsing `
        -TimeoutSec 10
    Write-Host "MinIO HTTP status: $($minioResponse.StatusCode)"
}
catch {
    Write-Host "MinIO check failed: $($_.Exception.Message)" -ForegroundColor Red
}

Write-Host ""
Write-Host "=== 3. MinIO buckets ==="
docker compose exec -T minio mc ls local

Write-Host ""
Write-Host "=== 4. ClickHouse query ==="
try {
    $clickhouseResponse = Invoke-WebRequest `
        -Uri "http://localhost:8123/?user=admin&password=clickhouse123&query=SELECT%201" `
        -UseBasicParsing `
        -TimeoutSec 10
    Write-Host "ClickHouse result: $($clickhouseResponse.Content.Trim())"
}
catch {
    Write-Host "ClickHouse check failed: $($_.Exception.Message)" -ForegroundColor Red
}

Write-Host ""
Write-Host "=== 5. Redis service-name connection ==="
docker compose exec -T redis-replica `
    redis-cli -h redis-master -p 6379 PING

Write-Host ""
Write-Host "=== 6. Redis master replication ==="
docker compose exec -T redis-master redis-cli INFO replication

Write-Host ""
Write-Host "=== 7. Redis replica replication ==="
docker compose exec -T redis-replica redis-cli INFO replication

Write-Host ""
Write-Host "=== 8. Redis sync test ==="
docker compose exec -T redis-master redis-cli SET test:key hello
Start-Sleep -Milliseconds 700
docker compose exec -T redis-replica redis-cli GET test:key

Read-Host "Press Enter to close"