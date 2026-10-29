$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$FlinkDir = Join-Path (Split-Path -Parent $ScriptDir) "flink"

Write-Host "=== Deploying Flink SQL Jobs ==="

$topics = @(
    "inventory.raw_customers", "inventory.raw_sales", "inventory.raw_inventory",
    "inventory.raw_shipments", "inventory.raw_sensors", "transform.inventory",
    "inventory.commands", "inventory.events", "inventory.command-results",
    "inventory.opening_balances.v2"
)
foreach ($topic in $topics) {
    docker exec retail-kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1 | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Failed to create Kafka topic $topic" }
}

$jobs = @(
    @{ File = "stock_availability.sql"; Name = "insert-into_default_catalog.default_database.stock_availability" },
    @{ File = "low_stock_alerts.sql"; Name = "insert-into_default_catalog.default_database.inventory_alerts_sink" },
    @{ File = "transform_inventory.sql"; Name = "insert-into_default_catalog.default_database.inventory_health_stream" }
)

foreach ($job in $jobs) {
    $running = (Invoke-RestMethod -Uri "http://localhost:8082/jobs/overview").jobs |
        Where-Object { $_.name -eq $job.Name -and $_.state -eq "RUNNING" }
    if ($running) {
        Write-Host "Skipping $($job.File): already RUNNING."
        continue
    }
    $local = Join-Path $FlinkDir $job.File
    $remote = "/tmp/$($job.File)"
    docker cp $local "retail-flink-jobmanager:$remote"
    if ($LASTEXITCODE -ne 0) { throw "Failed to copy $($job.File)" }
    Write-Host "Submitting $($job.File)..."
    docker exec -i retail-flink-jobmanager /opt/flink/bin/sql-client.sh -f $remote
    if ($LASTEXITCODE -ne 0) { throw "Failed to submit $($job.File)" }
}

Start-Sleep -Seconds 3
$overview = Invoke-RestMethod -Uri "http://localhost:8082/jobs/overview" -Method Get
foreach ($job in $jobs) {
    $running = $overview.jobs | Where-Object { $_.name -eq $job.Name -and $_.state -eq "RUNNING" }
    if (-not $running) { throw "Flink job is not RUNNING: $($job.File)" }
}

Write-Host "`n=== Flink Running Jobs ==="
try {
    $overview.jobs | ForEach-Object { Write-Host "$($_.name): $($_.state)" }
} catch {
    Write-Host "Unable to query Flink REST API at http://localhost:8082"
}
