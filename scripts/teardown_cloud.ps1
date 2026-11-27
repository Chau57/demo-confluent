<#
.SYNOPSIS
  Delete the billable RetailSync resources in Confluent Cloud.

.DESCRIPTION
  Discovers resources in the environment by name prefix (not by IDs in .env, which go stale when
  the cluster is recreated) and deletes them in dependency order:

    1. local Kafka Connect container (self-managed connectors)
    2. fully managed connectors on the Kafka cluster
    3. Flink statements in the compute pool
    4. Flink compute pool
    5. Kafka cluster
    6. (optional) API keys scoped to the deleted cluster

  Not deleted: the environment and its Schema Registry (Stream Governance), because they cannot be
  removed separately from the environment. Delete the environment in the Cloud Console if you want
  those gone too. Postgres containers, the backend and Grafana are local and are left running.

  Needs `confluent login` first. Run with -DryRun to list what would be deleted.

.EXAMPLE
  .\scripts\teardown_cloud.ps1 -DryRun
  .\scripts\teardown_cloud.ps1
  .\scripts\teardown_cloud.ps1 -Force -DeleteApiKeys
#>
[CmdletBinding()]
param(
    [string]$Environment,
    [string]$NamePrefix = "retailsync",
    [string]$Cloud = "aws",
    [string]$Region = "us-east-1",
    [string]$ConnectContainer = "retail-connect",
    [switch]$DryRun,
    [switch]$Force,
    [switch]$DeleteApiKeys,
    [switch]$SkipLocal
)
Set-StrictMode -Version Latest
# Native commands write notices to stderr (for example the Flink endpoint line). Do not turn those
# into terminating errors; success is judged by $LASTEXITCODE instead.
$ErrorActionPreference = "Continue"
$RootDir = Split-Path -Parent $PSScriptRoot

function Get-EnvValue([string]$Name) {
    $file = Join-Path $RootDir ".env"
    if (-not (Test-Path $file)) { return $null }
    foreach ($line in Get-Content $file) {
        if ($line -match "^\s*$Name\s*=\s*(.*)$") { return $matches[1].Trim() }
    }
    return $null
}

function Invoke-Cli([string[]]$CliArgs) {
    $out = & confluent @CliArgs 2>$null
    if ($LASTEXITCODE -ne 0) { throw "confluent $($CliArgs -join ' ') failed (exit $LASTEXITCODE)" }
    return ($out -join "`n")
}

# List commands print plain text such as "None found." when empty, so only parse real JSON.
function Get-CliJson([string[]]$CliArgs) {
    $raw = Invoke-Cli ($CliArgs + @("-o", "json"))
    if ($raw -notmatch '^\s*[\[{]') { return }
    # Windows PowerShell 5.1 emits a JSON array as ONE object. Assign it first, then enumerate.
    $parsed = ConvertFrom-Json $raw
    foreach ($item in $parsed) { $item }
}

function Invoke-Delete([string]$Label, [string[]]$CliArgs) {
    if ($DryRun) { Write-Host "  [dry-run] would delete $Label"; return }
    Write-Host "  deleting $Label"
    try { Invoke-Cli $CliArgs | Out-Null }
    catch { Write-Warning "failed to delete ${Label}: $($_.Exception.Message)"; $script:failed++ }
}

$script:failed = 0

if (-not $Environment) { $Environment = Get-EnvValue "CONFLUENT_ENVIRONMENT_ID" }
if (-not $Environment) { throw "Pass -Environment env-xxxx or set CONFLUENT_ENVIRONMENT_ID in .env" }

if (-not (Get-Command confluent -ErrorAction SilentlyContinue)) { throw "Confluent CLI not found on PATH" }
& confluent environment describe $Environment *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Cannot read environment $Environment. Run 'confluent login' (the token may have expired) and check the ID."
}

# --- Discover -------------------------------------------------------------------------------
$clusters = @(Get-CliJson @("kafka", "cluster", "list", "--environment", $Environment) | Where-Object { $_.name -like "$NamePrefix*" })
$pools = @(Get-CliJson @("flink", "compute-pool", "list", "--environment", $Environment) | Where-Object { $_.name -like "$NamePrefix*" })

Write-Host "Environment $Environment (name prefix '$NamePrefix')"
Write-Host "  Kafka clusters : $(if ($clusters) { ($clusters | ForEach-Object { "$($_.id) ($($_.name))" }) -join ', ' } else { 'none' })"
Write-Host "  Flink pools    : $(if ($pools) { ($pools | ForEach-Object { "$($_.id) ($($_.name))" }) -join ', ' } else { 'none' })"

if (-not $clusters -and -not $pools) {
    Write-Host "Nothing billable to delete."
    exit 0
}

if (-not $DryRun -and -not $Force) {
    Write-Warning "This permanently deletes the resources above, including topics, data and Flink statements."
    if ((Read-Host "Type DELETE to continue") -cne "DELETE") { Write-Host "Aborted."; exit 1 }
}

# --- 1. Local Connect -----------------------------------------------------------------------
if (-not $SkipLocal) {
    Write-Host "1. Local Kafka Connect container"
    $running = & docker ps --filter "name=^$ConnectContainer$" --format "{{.Names}}" 2>$null
    if ($running) {
        if ($DryRun) { Write-Host "  [dry-run] would stop $ConnectContainer" }
        else { Write-Host "  stopping $ConnectContainer"; & docker stop $ConnectContainer *> $null }
    } else { Write-Host "  not running" }
}

# --- 2. Managed connectors ------------------------------------------------------------------
Write-Host "2. Managed connectors"
$found = $false
foreach ($c in $clusters) {
    foreach ($conn in @(Get-CliJson @("connect", "cluster", "list", "--cluster", $c.id, "--environment", $Environment))) {
        $found = $true
        Invoke-Delete "connector $($conn.name) ($($conn.id))" @("connect", "cluster", "delete", $conn.id, "--cluster", $c.id, "--environment", $Environment, "--force")
    }
}
if (-not $found) { Write-Host "  none" }

# --- 3. Flink statements --------------------------------------------------------------------
Write-Host "3. Flink statements"
$found = $false
foreach ($p in $pools) {
    foreach ($s in @(Get-CliJson @("flink", "statement", "list", "--environment", $Environment, "--cloud", $Cloud, "--region", $Region, "--compute-pool", $p.id))) {
        $found = $true
        Invoke-Delete "statement $($s.name) [$($s.status)]" @("flink", "statement", "delete", $s.name, "--cloud", $Cloud, "--region", $Region, "--environment", $Environment, "--force")
    }
}
if (-not $found) { Write-Host "  none" }

# --- 4. Compute pools -----------------------------------------------------------------------
Write-Host "4. Flink compute pools"
foreach ($p in $pools) { Invoke-Delete "compute pool $($p.id) ($($p.name))" @("flink", "compute-pool", "delete", $p.id, "--environment", $Environment, "--force") }
if (-not $pools) { Write-Host "  none" }

# --- 5. Kafka clusters ----------------------------------------------------------------------
Write-Host "5. Kafka clusters"
foreach ($c in $clusters) { Invoke-Delete "cluster $($c.id) ($($c.name))" @("kafka", "cluster", "delete", $c.id, "--environment", $Environment, "--force") }
if (-not $clusters) { Write-Host "  none" }

# --- 6. API keys ----------------------------------------------------------------------------
if ($DeleteApiKeys) {
    Write-Host "6. API keys scoped to the deleted clusters"
    $ids = @($clusters | ForEach-Object { $_.id })
    $keys = @(Get-CliJson @("api-key", "list") | Where-Object { $ids -contains $_.resource })
    foreach ($k in $keys) { Invoke-Delete "api key $($k.key) ($($k.resource))" @("api-key", "delete", $k.key, "--force") }
    if (-not $keys) { Write-Host "  none" }
}

# --- Verify ---------------------------------------------------------------------------------
if ($DryRun) { Write-Host "Dry run only. Nothing was deleted."; exit 0 }

Write-Host "Verifying"
$leftClusters = @(Get-CliJson @("kafka", "cluster", "list", "--environment", $Environment) | Where-Object { $_.name -like "$NamePrefix*" })
$leftPools = @(Get-CliJson @("flink", "compute-pool", "list", "--environment", $Environment) | Where-Object { $_.name -like "$NamePrefix*" })
Write-Host "  Kafka clusters left : $($leftClusters.Count)"
Write-Host "  Flink pools left    : $($leftPools.Count)"
if ($leftClusters.Count -or $leftPools.Count -or $script:failed) {
    Write-Warning "Some resources remain or a delete failed. Re-run the script or check the Cloud Console."
    exit 1
}
Write-Host "Done. Environment $Environment and its Schema Registry still exist (not billed per use)."
