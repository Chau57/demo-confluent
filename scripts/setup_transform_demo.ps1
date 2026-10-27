param(
    [string]$ConnectUrl = "http://localhost:8083"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
$EnvFile = Join-Path $Root ".env"
$DebeziumPass = "retail_pass"
$WriterPass = "retail_pass"

if (Test-Path $EnvFile) {
    Get-Content $EnvFile | ForEach-Object {
        if ($_ -match "^\s*DEBEZIUM_PASS\s*=\s*(.*)$") { $DebeziumPass = $matches[1].Trim() }
        if ($_ -match "^\s*CDC_CONFLUENT_WRITER_PASS\s*=\s*(.*)$") { $WriterPass = $matches[1].Trim() }
    }
}

function Invoke-SqlFile([string]$Container, [string]$Database, [string]$Path, [string[]]$Variables = @()) {
    Write-Host "Applying $(Split-Path -Leaf $Path) to $Database..."
    $arguments = @("exec", "-i", $Container, "psql", "-v", "ON_ERROR_STOP=1", "-U", "retail_user", "-d", $Database)
    foreach ($variable in $Variables) { $arguments += @("-v", $variable) }
    Get-Content -LiteralPath $Path -Raw | docker @arguments
    if ($LASTEXITCODE -ne 0) { throw "SQL failed for $Database" }
}

Push-Location $Root
try {
    Invoke-SqlFile "retail-source-db" "retail_source" ".\db\migrations\003_transform_source.sql"
    Invoke-SqlFile "retail-confluent-target-db" "retail_confluent_target" ".\db\migrations\003_transform_target.sql"
    Invoke-SqlFile "retail-source-db" "retail_source" ".\confluent\01_source_replication_user.sql" @("debezium_pass=$DebeziumPass")
    Invoke-SqlFile "retail-confluent-target-db" "retail_confluent_target" ".\confluent\02_target_write_user.sql" @("cdc_pass=$WriterPass")

    & .\confluent\scripts\register_connectors.ps1 -ConnectUrl $ConnectUrl
    & .\confluent\scripts\deploy_flink_jobs.ps1
    & .\confluent\scripts\setup_ksql.ps1

    Write-Host ""
    Write-Host "Transformation lab is ready: http://localhost:8000/transforms"
    Write-Host "Confluent Control Center:   http://localhost:9021"
} finally {
    Pop-Location
}
