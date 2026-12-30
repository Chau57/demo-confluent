<#
Deploys the SKU_Availability_Agent (Confluent Real-Time Context Engine) to watsonx Orchestrate.
Needs the ADK `orchestrate` CLI (on PATH, or in the project's .venv) with an active environment.
Reads RTCE_API_KEY and RTCE_API_SECRET (a Confluent Cloud Global API key) from the root .env,
which is git-ignored. The secret is sent to the CLI and never printed.

Usage:  powershell -File confluent/agents/deploy_rtce_agent.ps1
#>
$ErrorActionPreference = 'Stop'
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$root = Resolve-Path (Join-Path $here '..\..')
$envFile = Get-Content (Join-Path $root '.env')

$venv = Join-Path $root '.venv\Scripts'
if (-not (Get-Command orchestrate -ErrorAction SilentlyContinue) -and (Test-Path $venv)) { $env:PATH = "$venv;$env:PATH" }
if (-not (Get-Command orchestrate -ErrorAction SilentlyContinue)) { throw 'orchestrate CLI not found. pip install ibm-watsonx-orchestrate' }
$env:PYTHONUTF8 = '1'

function Get-EnvValue([string]$name) {
    $line = $envFile | Where-Object { $_ -match "^$name=" } | Select-Object -First 1
    if (-not $line) { throw "$name is not set in .env (see .env.example)." }
    ($line -replace "^$name=", '').Trim()
}
function Invoke-Orchestrate([string[]]$cliArgs) {
    & orchestrate @cliArgs
    if ($LASTEXITCODE -ne 0) { throw "orchestrate $($cliArgs[0..1] -join ' ') failed (exit $LASTEXITCODE)" }
}

$mcpUrl = (Get-Content (Join-Path $here 'connections\confluent_rtce.yaml') | Where-Object { $_ -match 'server_url:' } | Select-Object -First 1) -replace '^\s*server_url:\s*', ''
$token = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("$(Get-EnvValue 'RTCE_API_KEY'):$(Get-EnvValue 'RTCE_API_SECRET')"))

Invoke-Orchestrate 'connections', 'import', '-f', (Join-Path $here 'connections\confluent_rtce.yaml')
foreach ($e in 'draft', 'live') {
    Invoke-Orchestrate 'connections', 'set-credentials', '-a', 'confluent_rtce', '--env', $e, '-e', "Authorization=Basic $token"
}

Invoke-Orchestrate 'toolkits', 'add', '--kind', 'mcp', '--name', 'confluent_rtce',
    '--description', 'Confluent Real-Time Context Engine: listTopics, getMetadata and queryData over Lightning Tables.',
    '--url', $mcpUrl, '--transport', 'streamable_http', '--tools', 'listTopics,getMetadata,queryData', '--app-id', 'confluent_rtce'

Invoke-Orchestrate 'agents', 'import', '-f', (Join-Path $here 'agents\sku_availability_agent.yaml')
Invoke-Orchestrate 'agents', 'deploy', '-n', 'SKU_Availability_Agent'
Write-Host 'Deployed SKU_Availability_Agent.'
