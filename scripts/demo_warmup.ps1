<#
.SYNOPSIS
  Generate traffic so every node in Stream Lineage / Grafana has recent activity.

.DESCRIPTION
  Stream Lineage is drawn from observed produce/consume activity, so idle topics and
  connectors disappear from it. This script drives the real FastAPI write path (source DB only)
  so each branch of the pipeline carries records:

    sale (create + complete order) -> inventory_balances, sales_orders, sales_order_items,
                                      inventory.availability,
                                      inventory.low_stock_alerts, replenishment.requests
    return                         -> sales_returns, sales_return_items
    restock                        -> restocks, inventory_balances
    transfer (request/ship/receive)-> stock_transfers, inventory_balances
    reference touch (optional)     -> categories, products, stores, customers
                                      (direct SQL in the source container, because the API has
                                       no write endpoint for reference data; no value changes)

  By default it runs a few cycles and exits. Use -Loop to keep lineage lit during a demo.

.EXAMPLE
  .\scripts\demo_warmup.ps1                       # 6 cycles, ~2 minutes
  .\scripts\demo_warmup.ps1 -Loop -IntervalSeconds 20
  .\scripts\demo_warmup.ps1 -SkipReference        # API only, no docker exec
#>
[CmdletBinding()]
param(
    [string]$ApiUrl = $(if ($env:RETAILSYNC_API_URL) { "$($env:RETAILSYNC_API_URL.TrimEnd('/'))/api" } else { 'http://localhost:8000/api' }),
    [string]$StoreCode = 'HCM-01',
    [int]$Cycles = 6,
    [int]$IntervalSeconds = 20,
    [switch]$Loop,
    [switch]$SkipReference,
    [string]$SourceContainer = 'retail-source-db'
)

$ErrorActionPreference = 'Stop'

function Invoke-Api {
    param([string]$Method, [string]$Path, $Body = $null, [string]$Key = $null)
    $headers = @{}
    if ($Key) { $headers['Idempotency-Key'] = $Key }
    $params = @{ Method = $Method; Uri = "$ApiUrl$Path"; Headers = $headers; TimeoutSec = 20 }
    if ($null -ne $Body) {
        $params['Body'] = ($Body | ConvertTo-Json -Depth 6)
        $params['ContentType'] = 'application/json'
    }
    try { Invoke-RestMethod @params }
    catch {
        $detail = ''
        if ($_.Exception.Response) {
            $reader = New-Object System.IO.StreamReader($_.Exception.Response.GetResponseStream())
            $detail = $reader.ReadToEnd()
        }
        throw "$Method $Path -> $($_.Exception.Message) $detail"
    }
}

# Windows PowerShell 5.1 returns a JSON array as one object; unroll it so @() sees the elements.
function Get-List([string]$Path) { @(Invoke-Api GET $Path | ForEach-Object { $_ }) }

function New-Key { "warmup:$([guid]::NewGuid().ToString('N'))" }

function Write-Step([string]$Text) {
    Write-Host ("[{0}] {1}" -f (Get-Date -Format 'HH:mm:ss'), $Text)
}

function Invoke-Safe([string]$Label, [scriptblock]$Action) {
    try { & $Action }
    catch { Write-Warning "$Label skipped: $($_.Exception.Message)" }
}

# Reference-data touch: an UPDATE writes a WAL record even when the value is unchanged, so the
# Debezium reference connector emits a change event without altering any business data.
function Invoke-ReferenceTouch {
    $sql = @(
        "UPDATE categories SET name = name WHERE category_id = (SELECT category_id FROM categories LIMIT 1);",
        "UPDATE products   SET updated_at = now() WHERE product_id = (SELECT product_id FROM products ORDER BY random() LIMIT 1);",
        "UPDATE stores     SET location = location WHERE code = '$StoreCode';",
        "UPDATE customers  SET name = name WHERE customer_id = (SELECT customer_id FROM customers ORDER BY random() LIMIT 1);"
    ) -join ' '
    $out = docker exec $SourceContainer psql -U retail_user -d retail_source -v ON_ERROR_STOP=1 -c $sql 2>&1
    if ($LASTEXITCODE -ne 0) { throw "docker exec failed: $out" }
    Write-Step 'reference touch: categories, products, stores, customers'
}

# --- preflight -------------------------------------------------------------------------------
$base = $ApiUrl -replace '/api$', ''
try { $null = Invoke-RestMethod -Uri "$base/health" -TimeoutSec 10 }
catch { throw "API not reachable at $base ($($_.Exception.Message)). Start the backend first." }

$stores = Get-List '/stores'
$store = $stores | Where-Object { $_.code -eq $StoreCode } | Select-Object -First 1
if (-not $store) { throw "Store $StoreCode not found. Run: scripts/demo.sh seed" }
# Transfers only run from a distribution center (DC) to a store.
$dc = Get-List '/stores?node_type=DC' | Select-Object -First 1
$products = Get-List '/products?limit=20'
$customers = Get-List '/customers?limit=10'
if ($products.Count -eq 0 -or $customers.Count -eq 0) { throw 'No products or customers. Run: scripts/demo.sh seed' }

Write-Step "warm-up against $ApiUrl, store $StoreCode, $(if ($Loop) { 'loop (Ctrl+C to stop)' } else { "$Cycles cycles" })"

# --- cycles ----------------------------------------------------------------------------------
$cycle = 0
while ($Loop -or $cycle -lt $Cycles) {
    $cycle++
    $product = $products | Get-Random
    $customer = $customers | Get-Random
    $qty = Get-Random -Minimum 1 -Maximum 4
    Write-Step "cycle $cycle, SKU $($product.sku)"

    # Sale: always. This is the main path through Debezium, Flink and the serving sinks.
    $order = $null
    Invoke-Safe 'sale' {
        $script:order = Invoke-Api POST '/orders' @{
            store_id    = $store.store_id
            customer_id = $customer.customer_id
            items       = @(@{ product_id = $product.product_id; quantity = $qty })
        } (New-Key)
        $script:done = Invoke-Api POST "/orders/$($script:order.order_id)/complete" $null (New-Key)
        Write-Step "sale: $qty x $($product.sku) -> order $($script:order.order_id)"
    }

    # Return one unit every second cycle: sales_returns CDC.
    if ($cycle % 2 -eq 0 -and $script:done) {
        Invoke-Safe 'return' {
            $item = $script:done.items[0]
            $null = Invoke-Api POST "/orders/$($script:order.order_id)/returns" @{
                items = @(@{ order_item_id = $item.order_item_id; quantity = 1; restockable = $true })
            } (New-Key)
            Write-Step 'return: 1 unit'
        }
    }

    # Supplier stock arrives at the DC only, then moves to the store by transfer, every third
    # cycle, so sales never exhaust the stock.
    if ($cycle % 3 -eq 0 -and $dc) {
        Invoke-Safe 'restock' {
            $null = Invoke-Api POST '/inventory/restocks' @{
                store_id = $dc.store_id; product_id = $product.product_id; quantity = 5
            } (New-Key)
            $t = Invoke-Api POST '/transfers' @{
                from_node_id = $dc.store_id; to_node_id = $store.store_id
                product_id = $product.product_id; quantity = 5
            } (New-Key)
            $t = Invoke-Api POST "/transfers/$($t.transfer_id)/ship" $null (New-Key)
            $null = Invoke-Api POST "/transfers/$($t.transfer_id)/receive" $null (New-Key)
            Write-Step "restock: +5 $($product.sku) via $($dc.code) -> $StoreCode"
        }
    }

    # Transfer every fifth cycle: stock_transfers CDC and a second inventory_balances change.
    if ($cycle % 5 -eq 0 -and $dc) {
        Invoke-Safe 'transfer' {
            $t = Invoke-Api POST '/transfers' @{
                from_node_id = $dc.store_id; to_node_id = $store.store_id
                product_id = $product.product_id; quantity = 1
            } (New-Key)
            $t = Invoke-Api POST "/transfers/$($t.transfer_id)/ship" $null (New-Key)
            $null = Invoke-Api POST "/transfers/$($t.transfer_id)/receive" $null (New-Key)
            Write-Step "transfer: 1 x $($product.sku) $($dc.code) -> $StoreCode"
        }
    }

    # Reference branch every fourth cycle (first cycle too, so it appears immediately).
    if (-not $SkipReference -and ($cycle -eq 1 -or $cycle % 4 -eq 0)) {
        Invoke-Safe 'reference touch' { Invoke-ReferenceTouch }
    }

    $script:done = $null
    if ($Loop -or $cycle -lt $Cycles) { Start-Sleep -Seconds $IntervalSeconds }
}

Write-Step 'done. Allow 1-2 minutes for Stream Lineage and Cloud metrics to show the traffic.'
