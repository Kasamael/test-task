<#
.SYNOPSIS
  Drives the whole TZ flow against docker-compose: merchant asks for a card -> card webhook ->
  bank reports the money -> "paid" webhook. Works in Windows PowerShell 5.1 and PowerShell 7.

.EXAMPLE
  ./scripts/demo.ps1                       # 3 payments end to end
  ./scripts/demo.ps1 -Scenario load -Count 200
  ./scripts/demo.ps1 -Scenario outage      # merchant-2 goes down: retries, breaker opens, then recovers
#>
param(
    [ValidateSet('happy', 'load', 'outage', 'unmatched')]
    [string]$Scenario = 'happy',
    [int]$Count = 3,
    [string]$Gateway = 'http://localhost:8080',
    [string]$Mock = 'http://localhost:8090'
)

$ErrorActionPreference = 'Stop'
$apiKeys = @{ 'merchant-1' = 'demo-key-1'; 'merchant-2' = 'demo-key-2' }
$bankToken = 'demo-bank-token'

function Request-Card([string]$merchant, [string]$orderId, [decimal]$amount) {
    $body = @{ orderId = $orderId; amount = $amount; currency = 'RUB' } | ConvertTo-Json
    $headers = @{ 'X-Merchant-Id' = $merchant; 'X-Api-Key' = $apiKeys[$merchant] }
    Invoke-RestMethod -Method Post -Uri "$Gateway/api/v1/payments" -Headers $headers -ContentType 'application/json' -Body $body
}

function Send-BankPayment([string]$card, [decimal]$amount) {
    $body = @{
        bankTransactionId = 'bank-' + [guid]::NewGuid().ToString('N').Substring(0, 12)
        cardNumber        = $card
        amount            = $amount
        currency          = 'RUB'
        occurredAt        = (Get-Date).ToUniversalTime().ToString('o')
    } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri "$Gateway/api/v1/bank/notifications" -Headers @{ 'X-Bank-Token' = $bankToken } -ContentType 'application/json' -Body $body
}

function Wait-Webhook([string]$merchant, [string]$orderId, [string]$type, [int]$timeoutSec = 30) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        # Assign first: Windows PowerShell 5.1 emits a JSON array as one object, the variable enumerates it.
        $got = Invoke-RestMethod -Uri "$Mock/webhooks?merchantId=$merchant&orderId=$orderId"
        $hit = $got | Where-Object { $_.type -eq $type } | Select-Object -First 1
        if ($hit) { return $hit }
        Start-Sleep -Milliseconds 300
    }
    throw "No $type webhook for $merchant/$orderId within $timeoutSec s"
}

function Invoke-FullFlow([string]$merchant, [string]$orderId, [decimal]$amount, [int]$timeoutSec = 30) {
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $accepted = Request-Card $merchant $orderId $amount
    $issued = Wait-Webhook $merchant $orderId 'CARD_ISSUED' $timeoutSec
    Send-BankPayment $issued.cardNumber $amount | Out-Null
    $paid = Wait-Webhook $merchant $orderId 'PAYMENT_SUCCEEDED' $timeoutSec
    $card = $issued.cardNumber
    '{0,-11} {1,-22} {2,8} card {3}****{4}  {5} in {6} ms  correlationId={7}' -f $merchant, $orderId, $amount,
        $card.Substring(0, 4), $card.Substring($card.Length - 4), $paid.status, $sw.ElapsedMilliseconds, $accepted.correlationId
}

$run = (Get-Date).ToString('HHmmss')

switch ($Scenario) {
    'happy' {
        Write-Host "Full flow for $Count payments" -ForegroundColor Cyan
        1..$Count | ForEach-Object {
            Invoke-FullFlow 'merchant-1' "order-$run-$_" (Get-Random -Minimum 500 -Maximum 5000)
        }
    }

    'load' {
        Write-Host "Sending $Count card requests..." -ForegroundColor Cyan
        $sw = [Diagnostics.Stopwatch]::StartNew()
        $orders = 1..$Count | ForEach-Object {
            $merchant = if ($_ % 2) { 'merchant-1' } else { 'merchant-2' }
            # Amounts are unique within the run, so 30 demo cards are enough for every request.
            $amount = 1000 + $_
            Request-Card $merchant "load-$run-$_" $amount | Out-Null
            [pscustomobject]@{ Merchant = $merchant; OrderId = "load-$run-$_"; Amount = $amount }
        }
        Write-Host ("Accepted {0} requests in {1} ms; paying them..." -f $Count, $sw.ElapsedMilliseconds)
        foreach ($o in $orders) {
            $issued = Wait-Webhook $o.Merchant $o.OrderId 'CARD_ISSUED' 60
            Send-BankPayment $issued.cardNumber $o.Amount | Out-Null
        }
        foreach ($o in $orders) { Wait-Webhook $o.Merchant $o.OrderId 'PAYMENT_SUCCEEDED' 60 | Out-Null }
        Write-Host ("All {0} payments paid and confirmed in {1} ms" -f $Count, $sw.ElapsedMilliseconds) -ForegroundColor Green
    }

    'outage' {
        Write-Host 'merchant-2 starts answering 503 to every webhook' -ForegroundColor Yellow
        Invoke-RestMethod -Method Put -Uri "$Mock/admin/failure-rate?merchantId=merchant-2&rate=1.0" | Out-Null
        1..6 | ForEach-Object { Request-Card 'merchant-2' "outage-$run-$_" (700 + $_) | Out-Null }
        Write-Host 'merchant-1 is unaffected by merchant-2 breaker:'
        Invoke-FullFlow 'merchant-1' "healthy-$run" 777
        Write-Host 'Breaker state is on the Grafana dashboard (Circuit breaker state). Restoring merchant-2 in 20 s...'
        Start-Sleep -Seconds 20
        Invoke-RestMethod -Method Put -Uri "$Mock/admin/failure-rate?merchantId=merchant-2&rate=0" | Out-Null
        Write-Host 'merchant-2 is back; postponed webhooks should arrive:' -ForegroundColor Cyan
        1..6 | ForEach-Object {
            $hit = Wait-Webhook 'merchant-2' "outage-$run-$_" 'CARD_ISSUED' 90
            '{0} delivered after outage: {1}' -f "outage-$run-$_", $hit.type
        }
    }

    'unmatched' {
        Write-Host 'Bank reports money with no pending payment: kept for reconciliation' -ForegroundColor Cyan
        Send-BankPayment '2200000000000012' 13.37
        Write-Host 'Check: docker compose exec postgres psql -U payments -d processing -c "select * from unmatched_bank_payments"'
    }
}
