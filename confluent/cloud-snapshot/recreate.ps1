# Recreate the RetailSync Confluent Cloud setup that was torn down.
# Prereq: `confluent login`. Creates BILLABLE resources (Basic cluster, Flink compute pool).
# New IDs and API keys are generated; update the two .env files with them afterwards
# (see root.env.redacted and infrastructure.env.redacted for the variable names).
param(
    [string]$Environment = "env-rgnp6k",
    [string]$Cloud = "aws",
    [string]$Region = "us-east-1"
)
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path

Write-Host "Creating Kafka cluster..."
$cluster = confluent kafka cluster create retailsync --cloud $Cloud --region $Region --type basic `
    --environment $Environment -o json | ConvertFrom-Json
Write-Host "Cluster $($cluster.id)  bootstrap $($cluster.endpoint)"
do { Start-Sleep 10; $up = (confluent kafka cluster describe $cluster.id --environment $Environment -o json | ConvertFrom-Json).status } until ($up -eq "UP")

Write-Host "Creating Flink compute pool..."
$pool = confluent flink compute-pool create retailsync-pool --cloud $Cloud --region $Region `
    --max-cfu 5 --environment $Environment -o json | ConvertFrom-Json
Write-Host "Compute pool $($pool.id)"

Write-Host "Creating topics from topics.json / topic-configs.json..."
$configs = Get-Content (Join-Path $here "topic-configs.json") -Raw | ConvertFrom-Json
$topics = Get-Content (Join-Path $here "topics.json") -Raw | ConvertFrom-Json
foreach ($t in $topics) {
    if ($t.name -like "_*" -and $t.name -notlike "__debezium*") { continue }
    $c = ($configs | Where-Object topic -eq $t.name).config | Where-Object { $_.name -eq "cleanup.policy" }
    $args = @("kafka", "topic", "create", $t.name, "--partitions", $t.partition_count,
              "--cluster", $cluster.id, "--environment", $Environment, "--if-not-exists")
    if ($c) { $args += @("--config", "cleanup.policy=$($c.value)") }
    & confluent @args
}

Write-Host @"

Next steps (secrets are shown once, write them into the git-ignored .env files):
  confluent api-key create --resource $($cluster.id) --environment $Environment          # KAFKA_SASL_USERNAME/PASSWORD
  confluent schema-registry cluster describe --environment $Environment                  # SCHEMA_REGISTRY_URL, lsrc id
  confluent api-key create --resource <lsrc-id> --environment $Environment               # SCHEMA_REGISTRY_API_KEY/SECRET
  confluent api-key create --resource flink --cloud $Cloud --region $Region --environment $Environment   # FLINK_API_KEY/SECRET
Then update CONFLUENT_CLUSTER_NAME=$($cluster.id) and CONFLUENT_FLINK_COMPUTE_POOL_ID=$($pool.id) in .env and run:
  .\.venv\Scripts\python run_flink_sql.py
"@
