param(
    [string]$ConnectUrl = "http://localhost:8083",
    # Deploy against Confluent Cloud Schema Registry (credentials from infrastructure/.env).
    [switch]$Cloud
)
$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RootDir = Split-Path -Parent (Split-Path -Parent $ScriptDir)
$ConnectorsDir = Join-Path $RootDir "confluent/connectors"
$EnvFile = Join-Path $RootDir ".env"
if (Test-Path $EnvFile) {
    Get-Content $EnvFile | ForEach-Object {
        if ($_ -match "^\s*DEBEZIUM_PASS\s*=\s*(.*)$") { $env:DEBEZIUM_PASS = $matches[1].Trim() }
        if ($_ -match "^\s*CDC_CONFLUENT_WRITER_PASS\s*=\s*(.*)$") { $env:CDC_CONFLUENT_WRITER_PASS = $matches[1].Trim() }
    }
}
if (-not $env:DEBEZIUM_PASS -or -not $env:CDC_CONFLUENT_WRITER_PASS) {
    throw "Set DEBEZIUM_PASS and CDC_CONFLUENT_WRITER_PASS in .env"
}
if ($Cloud) {
    $CloudEnvFile = Join-Path $RootDir "infrastructure/.env"
    if (-not (Test-Path $CloudEnvFile)) { throw "Missing infrastructure/.env (see docs/confluent-cloud-setup.md)" }
    $cloudVars = @{}
    Get-Content $CloudEnvFile | ForEach-Object {
        if ($_ -match "^\s*([A-Z_]+)\s*=\s*(.*)$") { $cloudVars[$matches[1]] = $matches[2].Trim() }
    }
    foreach ($name in "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET") {
        if (-not $cloudVars[$name]) { throw "Set $name in infrastructure/.env" }
    }
    $srUrl = $cloudVars["SCHEMA_REGISTRY_URL"]
    $srUserInfo = "$($cloudVars['SCHEMA_REGISTRY_API_KEY']):$($cloudVars['SCHEMA_REGISTRY_API_SECRET'])"
}
do {
    try { Invoke-RestMethod "$ConnectUrl/connectors" -TimeoutSec 3 | Out-Null; $ready = $true }
    catch { Write-Host "Waiting for Kafka Connect at $ConnectUrl..."; Start-Sleep 3 }
} until ($ready)

$files = @(
    "debezium-reference.json", "debezium-transactions.json", "jdbc-sink-categories.json", "jdbc-sink-stores.json",
    "jdbc-sink-customers.json", "jdbc-sink-products.json", "jdbc-sink-sales-orders.json",
    "jdbc-sink-sales-order-items.json", "jdbc-sink-sales-returns.json",
    "jdbc-sink-sales-return-items.json", "jdbc-sink-balances.json", "jdbc-sink-restocks.json",
    "jdbc-sink-stock-transfers.json",
    "serving-sink-inventory-availability.json", "serving-sink-customer-loyalty.json",
    "serving-sink-low-stock-alerts.json"
)
foreach ($file in $files) {
    $document = Get-Content (Join-Path $ConnectorsDir $file) -Raw | ConvertFrom-Json
    if ($document.config.'connection.password') {
        $document.config.'connection.password' = $document.config.'connection.password'.Replace('${env:CDC_CONFLUENT_WRITER_PASS}', $env:CDC_CONFLUENT_WRITER_PASS)
    }
    if ($document.config.'database.password') {
        $document.config.'database.password' = $document.config.'database.password'.Replace('${env:DEBEZIUM_PASS}', $env:DEBEZIUM_PASS)
    }
    if ($Cloud) {
        foreach ($side in "key", "value") {
            $document.config | Add-Member -Force -NotePropertyName "$side.converter.schema.registry.url" -NotePropertyValue $srUrl
            $document.config | Add-Member -Force -NotePropertyName "$side.converter.basic.auth.credentials.source" -NotePropertyValue "USER_INFO"
            $document.config | Add-Member -Force -NotePropertyName "$side.converter.basic.auth.user.info" -NotePropertyValue $srUserInfo
        }
    }
    $body = $document.config | ConvertTo-Json -Depth 20
    Invoke-RestMethod "$ConnectUrl/connectors/$($document.name)/config" -Method Put -ContentType "application/json" -Body $body | Out-Null
    Write-Host "Configured $($document.name)"
}
$obsolete = @(
    "retailsync-debezium-source", "retail-debezium-source", "retail-jdbc-sink-products", "retail-jdbc-sink-stores",
    "retail-jdbc-sink-balances", "retail-jdbc-sink-movements", "retailsync-jdbc-sink-inventory-movements",
    "retail-route-sink-customers",
    "retail-route-sink-sales", "retail-route-sink-shipments", "retail-route-sink-sensors",
    "retail-transform-sink-inventory", "retail-transform-sink-customers",
    "retail-transform-sink-sales", "retail-transform-sink-shipments", "retail-transform-sink-sensors"
)
foreach ($name in $obsolete) {
    try { Invoke-RestMethod "$ConnectUrl/connectors/$name" -Method Delete | Out-Null } catch {
        if ($_.Exception.Response.StatusCode.value__ -ne 404) { throw }
    }
}
Write-Host "RetailSync CDC connectors deployed."
