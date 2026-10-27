param(
    [string]$KsqlUrl = "http://localhost:8088"
)

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$PyScript = Join-Path $ScriptDir "init_real_ksql.py"

Write-Host "Checking ksqlDB Server at $KsqlUrl..."
$maxAttempts = 30
$attempt = 0
while ($attempt -lt $maxAttempts) {
    try {
        $health = Invoke-RestMethod -Uri "$KsqlUrl/info" -Method Get -TimeoutSec 3
        Write-Host "ksqlDB Server is ready (version $($health.KsqlServerInfo.version))."
        break
    } catch {
        $attempt++
        Write-Host "Waiting for ksqlDB Server ($attempt/$maxAttempts)..."
        Start-Sleep -Seconds 3
    }
}

if ($attempt -ge $maxAttempts) {
    Write-Warning "ksqlDB Server did not respond in time. Proceeding anyway."
    return
}

Write-Host "Executing Python ksqlDB Stream Processing deployment: $PyScript..."
python $PyScript

Write-Host "`nksqlDB Stream Processing topology deployed successfully!"
Write-Host "You can now view the interactive Flow Lineage diagram in Control Center at http://localhost:9021/clusters"
