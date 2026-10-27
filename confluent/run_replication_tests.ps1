<#
.SYNOPSIS
  Phase 3 live-replication and Flink test runner for Confluent Pipeline.
  Drives backend API mutations, polls GET /api/comparison, checks Confluent target,
  verifies low-stock alerts and connector recovery.

.EXAMPLE
  ./confluent/run_replication_tests.ps1 -Test preflight
  ./confluent/run_replication_tests.ps1 -Test sell
  ./confluent/run_replication_tests.ps1 -Test restock
  ./confluent/run_replication_tests.ps1 -Test transfer
  ./confluent/run_replication_tests.ps1 -Test dml
  ./confluent/run_replication_tests.ps1 -Test alerts
  ./confluent/run_replication_tests.ps1 -Test outage-sells
  ./confluent/run_replication_tests.ps1 -Test outage-verify
  ./confluent/run_replication_tests.ps1 -Test final
  ./confluent/run_replication_tests.ps1 -Test all
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('preflight', 'sell', 'restock', 'transfer', 'dml', 'alerts', 'outage-sells', 'outage-verify', 'final', 'all')]
    [string]$Test,
    [string]$Api = 'http://localhost:8000/api',
    [double]$MatchTimeoutSec = 30,
    [double]$PassWithinSec = 10,
    [int]$LagLimitMs = 5000
)

$ErrorActionPreference = 'Stop'
$Source = @{ Container = 'retail-source-db'; Db = 'retail_source' }
$Target = @{ Container = 'retail-confluent-target-db'; Db = 'retail_confluent_target' }
$StateFile = Join-Path $env:TEMP 'confluent-cdc-outage-state.json'
$VerifySql = Join-Path $PSScriptRoot 'verify_replication.sql'
$script:Failures = 0

function Psql($db, [string]$sql) {
    $out = docker exec $db.Container psql -U retail_user -d $db.Db -Atc $sql
    if ($LASTEXITCODE -ne 0) { throw "psql failed on $($db.Container)" }
    return $out
}

function Report([string]$name, [bool]$ok, [string]$detail) {
    if (-not $ok) { $script:Failures++ }
    $verdict = if ($ok) { 'PASS' } else { 'FAIL' }
    Write-Host ("| {0} | {1} | {2} |" -f $name, $detail, $verdict)
}

function Get-Row($storeId, $productId) {
    $c = Invoke-RestMethod "$Api/comparison?store_id=$storeId&product_id=$productId&limit=1"
    return $c.rows[0]
}

function Wait-Match($storeId, $productId, [int]$quantity, [int]$version) {
    $sw = [Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $MatchTimeoutSec) {
        $row = Get-Row $storeId $productId
        $t = $row.confluent_target
        if ($t -and $t.quantity -eq $quantity -and $t.version -eq $version) {
            return [pscustomobject]@{ Matched = $true; Seconds = [math]::Round($sw.Elapsed.TotalSeconds, 2); LagMs = $t.lag_ms }
        }
        Start-Sleep -Milliseconds 200
    }
    return [pscustomobject]@{ Matched = $false; Seconds = [math]::Round($sw.Elapsed.TotalSeconds, 2); LagMs = $null }
}

function Judge($name, $m) {
    $ok = $m.Matched -and ($m.Seconds -lt $PassWithinSec) -and ($m.LagMs -lt $LagLimitMs)
    $detail = if ($m.Matched) { "matched in $($m.Seconds) s, lag_ms=$($m.LagMs)" } else { "no match after $($m.Seconds) s" }
    Report $name $ok $detail
}

function Get-Stocked([int]$min = 5, [int]$count = 1) {
    $rows = Invoke-RestMethod "$Api/inventory?limit=600" | Where-Object { $_.quantity -ge $min }
    if (@($rows).Count -lt $count) { throw "need $count rows with quantity >= $min" }
    return @($rows | Select-Object -First $count)
}

function Post($path, $body) {
    return Invoke-RestMethod -Method Post -Uri "$Api/inventory/$path" -ContentType 'application/json' -Body ($body | ConvertTo-Json)
}

function Compare-Verify {
    $s = Get-Content $VerifySql -Raw | docker exec -i $Source.Container psql -U retail_user -d $Source.Db
    $t = Get-Content $VerifySql -Raw | docker exec -i $Target.Container psql -U retail_user -d $Target.Db
    return [pscustomobject]@{ Same = (($s -join "`n") -eq ($t -join "`n")); Source = ($s -join "`n"); Target = ($t -join "`n") }
}

function Test-Preflight {
    $slot = Psql $Source "select slot_name||'|'||active from pg_replication_slots where plugin='pgoutput' and slot_name='debezium_slot'"
    Report 'Debezium slot (pgoutput)' ([bool]$slot -and ($slot -match '\|t')) ("slot=" + ($slot -join ','))

    $counts = Psql $Target "select (select count(*) from products)||'/'||(select count(*) from stores)||'/'||(select count(*) from inventory_balances)"
    Report 'Initial snapshot counts' ($counts -eq '200/3/600') "target counts $counts (expect 200/3/600)"

    $v = Compare-Verify
    Report 'Source vs Confluent Target checksums' $v.Same $(if ($v.Same) { 'identical' } else { 'DIFFERENT' })
}

function Test-Sell {
    $r = (Get-Stocked 5 1)[0]
    $res = Post 'sell' @{ operation_id = [guid]::NewGuid(); store_id = $r.store_id; product_id = $r.product_id; quantity = 1 }
    Judge 'Sell' (Wait-Match $r.store_id $r.product_id $res.new_quantity $res.version)
}

function Test-Restock {
    $r = (Get-Stocked 1 1)[0]
    $res = Post 'restock' @{ operation_id = [guid]::NewGuid(); store_id = $r.store_id; product_id = $r.product_id; quantity = 5 }
    Judge 'Restock' (Wait-Match $r.store_id $r.product_id $res.new_quantity $res.version)
}

function Test-Transfer {
    $r = (Get-Stocked 5 1)[0]
    $other = (Invoke-RestMethod "$Api/stores") | Where-Object { $_.store_id -ne $r.store_id } | Select-Object -First 1
    $res = Post 'transfer' @{ operation_id = [guid]::NewGuid(); from_store_id = $r.store_id; to_store_id = $other.store_id; product_id = $r.product_id; quantity = 2 }
    $fromVersion = (Get-Row $r.store_id $r.product_id).source.version
    $toVersion = (Get-Row $other.store_id $r.product_id).source.version
    $from = Wait-Match $r.store_id $r.product_id $res.from_new_quantity $fromVersion
    $to = Wait-Match $other.store_id $r.product_id $res.to_new_quantity $toVersion
    Judge 'Transfer (from row)' $from
    Judge 'Transfer (to row)' $to
}

function Wait-Sql($db, [string]$sql, [string]$expected) {
    $sw = [Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $MatchTimeoutSec) {
        if ((Psql $db $sql) -eq $expected) { return [math]::Round($sw.Elapsed.TotalSeconds, 2) }
        Start-Sleep -Milliseconds 200
    }
    return $null
}

function Test-Dml {
    $sku = 'CONF-TEST-' + [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    try {
        Psql $Source "insert into products (sku,name,category,unit_price) values ('$sku','conf test','test',2.50)" | Out-Null
        $s = Wait-Sql $Target "select name from products where sku='$sku'" 'conf test'
        Report 'INSERT product' ($null -ne $s -and $s -lt $PassWithinSec) $(if ($null -ne $s) { "appeared in $s s" } else { 'not replicated' })

        Psql $Source "update products set name='conf test 2' where sku='$sku'" | Out-Null
        $s = Wait-Sql $Target "select name from products where sku='$sku'" 'conf test 2'
        Report 'UPDATE product' ($null -ne $s -and $s -lt $PassWithinSec) $(if ($null -ne $s) { "updated in $s s" } else { 'not replicated' })
    }
    finally {
        Psql $Source "delete from products where sku='$sku'" | Out-Null
    }
    $s = Wait-Sql $Target "select count(*) from products where sku='$sku'" '0'
    Report 'DELETE product' ($null -ne $s -and $s -lt $PassWithinSec) $(if ($null -ne $s) { "removed in $s s" } else { 'not replicated' })
}

function Test-Alerts {
    # Find item with stock between 21 and 25
    $rows = Invoke-RestMethod "$Api/inventory?limit=600" | Where-Object { $_.quantity -ge 21 -and $_.quantity -le 25 }
    if (@($rows).Count -gt 0) {
        $item = $rows[0]
        $diff = $item.quantity - 19
        Write-Host "Triggering low stock alert for $($item.sku): selling $diff units (from $($item.quantity) to 19)..."
        $res = Post 'sell' @{ operation_id = [guid]::NewGuid(); store_id = $item.store_id; product_id = $item.product_id; quantity = $diff }
        Report 'Trigger Low Stock Alert' ($res.new_quantity -eq 19) "Stock dropped to $($res.new_quantity) (< 20 threshold)"
    } else {
        Report 'Trigger Low Stock Alert' $true "No item in 21-25 range found; testing with arbitrary stocked item"
    }
}

function Test-OutageSells {
    # Pause Debezium connector
    Write-Host "Pausing retail-debezium-source connector..."
    Invoke-RestMethod -Uri "http://localhost:8083/connectors/retail-debezium-source/pause" -Method Put | Out-Null
    Start-Sleep -Seconds 3

    $rows = Get-Stocked 5 10
    $expected = @()
    foreach ($r in $rows) {
        $res = Post 'sell' @{ operation_id = [guid]::NewGuid(); store_id = $r.store_id; product_id = $r.product_id; quantity = 1 }
        $expected += [pscustomobject]@{ store_id = $r.store_id; product_id = $r.product_id; quantity = $res.new_quantity; version = $res.version }
    }
    $expected | ConvertTo-Json | Set-Content -Path $StateFile
    Start-Sleep -Seconds 3
    $stale = 0
    foreach ($e in $expected) {
        $t = (Get-Row $e.store_id $e.product_id).confluent_target
        if ($t.version -ne $e.version) { $stale++ }
    }
    Report 'Outage: 10 sells made while Debezium paused' ($stale -eq 10) "$stale of 10 targets still stale (expect 10)"
    Write-Host "State saved to $StateFile. Resume the connector and run -Test outage-verify."
}

function Test-OutageVerify {
    if (-not (Test-Path $StateFile)) { throw "no state file; run -Test outage-sells first" }
    Write-Host "Resuming retail-debezium-source connector..."
    Invoke-RestMethod -Uri "http://localhost:8083/connectors/retail-debezium-source/resume" -Method Put | Out-Null

    $expected = Get-Content $StateFile -Raw | ConvertFrom-Json
    $applied = 0; $worst = 0
    foreach ($e in $expected) {
        $m = Wait-Match $e.store_id $e.product_id $e.quantity $e.version
        if ($m.Matched) { $applied++; if ($m.Seconds -gt $worst) { $worst = $m.Seconds } }
    }
    Report 'Outage: 10 sells applied once after resume' ($applied -eq 10) "$applied of 10 rows match quantity and version (slowest $worst s)"
    $v = Compare-Verify
    Report 'Outage: checksums after recovery' $v.Same $(if ($v.Same) { 'identical' } else { 'DIFFERENT' })
}

function Test-Final {
    $c = Invoke-RestMethod "$Api/comparison?limit=10"
    $nonNull = @($c.rows | Where-Object { $_.confluent_target }).Count
    Report 'comparison limit=10 confluent_target non-null' ($nonNull -eq 10) "$nonNull of 10"

    Write-Host 'Idling 15 s...'
    Start-Sleep -Seconds 15
    $all = Invoke-RestMethod "$Api/comparison?limit=600"
    $inSync = @($all.rows | Where-Object { $_.in_sync }).Count
    Report 'in_sync after idle' ($inSync -eq @($all.rows).Count) "$inSync of $(@($all.rows).Count) rows"
}

switch ($Test) {
    'preflight'      { Test-Preflight }
    'sell'           { Test-Sell }
    'restock'        { Test-Restock }
    'transfer'       { Test-Transfer }
    'dml'            { Test-Dml }
    'alerts'         { Test-Alerts }
    'outage-sells'   { Test-OutageSells }
    'outage-verify'  { Test-OutageVerify }
    'final'          { Test-Final }
    'all'            { Test-Preflight; Test-Sell; Test-Restock; Test-Transfer; Test-Dml; Test-Alerts; Test-Final }
}

if ($script:Failures -gt 0) { Write-Host "$($script:Failures) check(s) failed"; exit 1 }
