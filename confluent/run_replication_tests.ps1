param([string]$Pytest = "python")
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$requiredContainers = @(
    "retail-source-db",
    "retail-confluent-target-db",
    "retail-kafka",
    "retail-schema-registry",
    "retail-connect"
)
$requiredConnectors = @(
    "retailsync-debezium-reference",
    "retailsync-debezium-transactions",
    "retailsync-jdbc-sink-categories",
    "retailsync-jdbc-sink-stores",
    "retailsync-jdbc-sink-customers",
    "retailsync-jdbc-sink-products",
    "retailsync-jdbc-sink-sales-orders",
    "retailsync-jdbc-sink-sales-order-items",
    "retailsync-jdbc-sink-sales-returns",
    "retailsync-jdbc-sink-sales-return-items",
    "retailsync-jdbc-sink-inventory-balances",
    "retailsync-jdbc-sink-restocks",
    "retailsync-jdbc-sink-stock-transfers"
)

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "Docker CLI was not found. Install and start Docker Desktop before running live CDC tests."
}
$dockerPath = (Get-Command docker).Source
$probeInfo = [Diagnostics.ProcessStartInfo]::new()
$probeInfo.FileName = $dockerPath
$probeInfo.Arguments = 'info --format "{{.ServerVersion}}"'
$probeInfo.UseShellExecute = $false
$probeInfo.RedirectStandardOutput = $true
$probeInfo.RedirectStandardError = $true
$probe = [Diagnostics.Process]::Start($probeInfo)
$probeOutput = $probe.StandardOutput.ReadToEnd()
$probeError = $probe.StandardError.ReadToEnd()
$probe.WaitForExit()
if ($probe.ExitCode -ne 0 -or [string]::IsNullOrWhiteSpace($probeOutput)) {
    throw "Docker Desktop is not running. Start Docker Desktop, wait until the engine is ready, then rerun this script."
}

$running = @(& docker ps --format '{{.Names}}')
if ($LASTEXITCODE -ne 0) { throw "Unable to inspect Docker containers." }
$missingContainers = @($requiredContainers | Where-Object { $_ -notin $running })
if ($missingContainers.Count -gt 0) {
    throw "Required containers are not running: $($missingContainers -join ', '). Run 'bash infrastructure/scripts/provision.sh' first."
}

try {
    Invoke-RestMethod "http://localhost:8083/connectors" -TimeoutSec 5 | Out-Null
} catch {
    throw "Kafka Connect is not reachable at http://localhost:8083. Wait for retail-connect to become ready."
}
$badConnectors = @()
foreach ($name in $requiredConnectors) {
    try {
        $status = Invoke-RestMethod "http://localhost:8083/connectors/$name/status" -TimeoutSec 5
        $states = @($status.connector.state) + @($status.tasks | ForEach-Object { $_.state })
        if ($states.Count -lt 2 -or @($states | Where-Object { $_ -ne "RUNNING" }).Count -gt 0) {
            $badConnectors += "$name=$($states -join '/')"
        }
    } catch {
        $badConnectors += "$name=MISSING"
    }
}
if ($badConnectors.Count -gt 0) {
    throw "CDC connectors are not ready: $($badConnectors -join ', '). Run 'bash infrastructure/scripts/deploy.sh connectors', then check 'bash confluent/scripts/cdc_lifecycle.sh status'."
}

Push-Location $root
try {
    $env:RETAILSYNC_CDC_LIVE = "1"
    & $Pytest -m pytest tests/test_cdc_replication.py -v
    if ($LASTEXITCODE -ne 0) { throw "CDC acceptance tests failed with exit code $LASTEXITCODE" }
} finally {
    Remove-Item Env:RETAILSYNC_CDC_LIVE -ErrorAction SilentlyContinue
    Pop-Location
}
