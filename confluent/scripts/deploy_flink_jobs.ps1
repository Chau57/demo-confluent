$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$FlinkDir = Join-Path (Split-Path -Parent $ScriptDir) "flink"

Write-Host "=== Deploying RetailSync Flink SQL Jobs (SPEC-004) ==="

$topics = @("inventory.availability", "inventory.low_stock_alerts", "customer.loyalty_scores", "replenishment.requests")
foreach ($topic in $topics) {
    if ($topic -eq "inventory.low_stock_alerts") {
        docker exec retail-kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1 --config cleanup.policy=delete --config retention.ms=604800000 | Out-Null
    } else {
        docker exec retail-kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1 --config cleanup.policy=compact | Out-Null
    }
}

$files = @("01_inventory_availability.sql", "02_low_stock_alerts.sql", "03_customer_loyalty.sql", "04_replenishment_requests.sql")

do {
    try {
        $overview = Invoke-RestMethod -Uri "http://localhost:8082/jobs/overview" -Method Get -TimeoutSec 3
        $ready = $true
    } catch {
        Write-Host "Waiting for Flink JobManager at http://localhost:8082..."
        Start-Sleep -Seconds 3
    }
} until ($ready)

foreach ($file in $files) {
    $local = Join-Path $FlinkDir $file
    if (-not (Test-Path $local)) {
        throw "Flink SQL file not found: $local"
    }
    $remote = "/tmp/$file"
    docker cp $local "retail-flink-jobmanager:$remote"
    Write-Host "Submitting $file to Flink JobManager..."
    docker exec -i retail-flink-jobmanager /opt/flink/bin/sql-client.sh -f $remote
}

Write-Host "`n=== Flink Running Jobs ==="
try {
    $overview = Invoke-RestMethod -Uri "http://localhost:8082/jobs/overview" -Method Get
    $overview.jobs | ForEach-Object { Write-Host "$($_.name): $($_.state)" }
} catch {
    Write-Host "Unable to query Flink REST API at http://localhost:8082"
}
Write-Host "RetailSync Flink jobs deployment completed."
