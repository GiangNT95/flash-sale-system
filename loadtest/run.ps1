# Creates a fresh product, runs k6 on the compose network, verifies Redis and the DB.
# Needs the stack up and seeded (scripts/seed.py).
#   .\loadtest\run.ps1                                            # 100 units, 500 req/s, 30 s
#   .\loadtest\run.ps1 -Units 5000 -Rate 100 -Duration 10m -Restarts 2   # soak
param(
    [int]$Units = 100,
    [int]$Rate = 500,
    [string]$Duration = "30s",
    [int]$Restarts = 0,
    [string]$AdminKey = "dev-admin-key"
)
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot
$api = "http://localhost:8000/api/v1"
$admin = @{ "X-Admin-Key" = $AdminKey }

$body = @{ name = "Load test"; price = "10"; quantity = $Units
    sale_starts_at = (Get-Date).ToUniversalTime().ToString("o") } | ConvertTo-Json
$product = (Invoke-RestMethod "$api/products" -Method Post -ContentType "application/json" -Headers $admin -Body $body).id
while ($null -eq (Invoke-RestMethod "$api/products/$product").available) { Start-Sleep 1 }
Write-Host "product $product loaded"

$k6 = "docker run --rm --network flashsale_default -v `"${PSScriptRoot}:/scripts`" " +
    "-e PRODUCT_ID=$product -e RATE=$Rate -e DURATION=$Duration grafana/k6 run --quiet /scripts/flash_sale.js"
$run = Start-Process cmd -ArgumentList "/c $k6" -PassThru -NoNewWindow
$null = $run.Handle  # keeps ExitCode readable

if ($Restarts -gt 0) {
    $seconds = [int]($Duration -replace "m$") * 60
    foreach ($i in 1..$Restarts) {
        Start-Sleep ([int]($seconds / ($Restarts + 1)))
        Write-Host "restarting the api ($i)"
        docker compose --project-directory $root restart api
    }
}
$run.WaitForExit()
Write-Host "k6 exit code $($run.ExitCode) (99 = a threshold failed)"

# The sweeps need up to ~25 s to settle what a restart left behind.
if ($Restarts -gt 0) { Start-Sleep 40 }
docker compose --project-directory $root exec -T api python scripts/verify_sale.py $product $Units
$verified = $LASTEXITCODE
Invoke-RestMethod "$api/products/$product" -Method Patch -ContentType "application/json" -Headers $admin -Body '{"is_active":false}' | Out-Null
exit $verified
