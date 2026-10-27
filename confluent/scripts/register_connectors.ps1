param(
    [string]$ConnectUrl = "http://localhost:8083"
)

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ConnectorsDir = Join-Path (Split-Path -Parent $ScriptDir) "connectors"
$EnvFile = Join-Path (Split-Path -Parent (Split-Path -Parent $ScriptDir)) ".env"

$DebeziumPass = "retail_pass"
$CdcWriterPass = "retail_pass"

if (Test-Path $EnvFile) {
    Get-Content $EnvFile | ForEach-Object {
        if ($_ -match "^\s*DEBEZIUM_PASS\s*=\s*(.*)$") { $DebeziumPass = $matches[1].Trim() }
        if ($_ -match "^\s*CDC_CONFLUENT_WRITER_PASS\s*=\s*(.*)$") { $CdcWriterPass = $matches[1].Trim() }
    }
}

Write-Host "Checking Kafka Connect at $ConnectUrl..."
while ($true) {
    try {
        $res = Invoke-RestMethod -Uri "$ConnectUrl/connectors" -Method Get -TimeoutSec 3
        break
    } catch {
        Write-Host "Waiting for Kafka Connect to be ready..."
        Start-Sleep -Seconds 3
    }
}
Write-Host "Kafka Connect is ready."

function Register-Connector([string]$jsonPath) {
    $raw = Get-Content $jsonPath -Raw
    $raw = $raw.Replace('${DEBEZIUM_PASS}', $DebeziumPass).Replace('${env:DEBEZIUM_PASS}', $DebeziumPass)
    $raw = $raw.Replace('${CDC_CONFLUENT_WRITER_PASS}', $CdcWriterPass).Replace('${env:CDC_CONFLUENT_WRITER_PASS}', $CdcWriterPass)

    $parsed = $raw | ConvertFrom-Json
    $name = $parsed.name
    $configJson = $parsed.config | ConvertTo-Json -Depth 10

    Write-Host "Registering connector: $name..."
    $response = Invoke-RestMethod -Uri "$ConnectUrl/connectors/$name/config" -Method Put -Body $configJson -ContentType "application/json"
    Write-Host "Connector $name configured."
}

Register-Connector (Join-Path $ConnectorsDir "debezium-source.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-products.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-stores.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-balances.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-movements.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-route-customers.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-route-sales.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-transform-inventory.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-route-shipments.json")
Register-Connector (Join-Path $ConnectorsDir "jdbc-sink-route-sensors.json")

$legacyConnectors = @(
    "retail-transform-sink-customers",
    "retail-transform-sink-sales",
    "retail-transform-sink-shipments",
    "retail-transform-sink-sensors"
)
foreach ($legacy in $legacyConnectors) {
    try {
        Invoke-RestMethod -Uri "$ConnectUrl/connectors/$legacy" -Method Delete | Out-Null
        Write-Host "Removed obsolete connector: $legacy"
    } catch {
        if ($_.Exception.Response.StatusCode.value__ -ne 404) { throw }
    }
}

Write-Host "`n=== Connector Statuses ==="
$connectors = @(
    "retail-debezium-source",
    "retail-jdbc-sink-products",
    "retail-jdbc-sink-stores",
    "retail-jdbc-sink-balances",
    "retail-jdbc-sink-movements",
    "retail-route-sink-customers",
    "retail-route-sink-sales",
    "retail-transform-sink-inventory",
    "retail-route-sink-shipments",
    "retail-route-sink-sensors"
)
foreach ($c in $connectors) {
    try {
        $status = Invoke-RestMethod -Uri "$ConnectUrl/connectors/$c/status" -Method Get
        Write-Host "Connector $c : $($status.connector.state)"
    } catch {
        Write-Host "Connector $c : NOT FOUND / ERROR"
    }
}
