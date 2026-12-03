<#
.SYNOPSIS
  End-to-end test of the TZ scenario on the whole docker-compose stack:
  merchant asks for a card -> merchant-mock receives the card number -> bank reports the money ->
  merchant-mock receives the "paid" webhook. Exit code 0 = passed, 1 = failed.

.EXAMPLE
  ./scripts/e2e.ps1               # build, start, test, stop
  ./scripts/e2e.ps1 -KeepRunning  # leave the stack up afterwards (for Grafana, logs)
#>
param(
    [switch]$KeepRunning,
    [int]$StartupTimeoutSec = 300
)

# Not 'Stop': Windows PowerShell 5.1 turns any stderr line of a native command (docker prints progress there)
# into a terminating error. Native calls are checked through $LASTEXITCODE instead; demo.ps1 throws on failure.
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
$failed = $false
try {
    Write-Host 'Building and starting the stack...' -ForegroundColor Cyan
    $output = docker compose up -d --build 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) { Write-Host $output; throw 'docker compose up failed' }

    # Ready = gateway answers and every processing/notification replica has started its Spring context.
    $replicas = @(docker compose ps -q processing-service notification-service).Count
    $deadline = (Get-Date).AddSeconds($StartupTimeoutSec)
    do {
        Start-Sleep -Seconds 3
        $gatewayUp = $true
        try { Invoke-RestMethod http://localhost:8080/actuator/health/readiness -ErrorAction Stop | Out-Null } catch { $gatewayUp = $false }
        $started = @(docker compose logs processing-service notification-service 2>&1 | Select-String 'Started (Processing|Notification)Application').Count
        if ((Get-Date) -gt $deadline) { throw "Stack not ready in $StartupTimeoutSec s (started $started of $replicas replicas)" }
    } until ($gatewayUp -and $started -ge $replicas)
    Write-Host "Stack is up: gateway + $replicas replicas" -ForegroundColor Cyan

    Write-Host 'Scenario: card request -> card webhook -> bank payment -> paid webhook' -ForegroundColor Cyan
    & (Join-Path $PSScriptRoot 'demo.ps1') -Scenario happy -Count 3

    Write-Host 'Scenario: 50 payments at once' -ForegroundColor Cyan
    & (Join-Path $PSScriptRoot 'demo.ps1') -Scenario load -Count 50

    Write-Host 'E2E PASSED' -ForegroundColor Green
} catch {
    $failed = $true
    Write-Host "E2E FAILED: $_" -ForegroundColor Red
    docker compose ps
} finally {
    if (-not $KeepRunning) {
        docker compose down 2>&1 | Out-Null
    }
    Pop-Location
}
if ($failed) { exit 1 } else { exit 0 }
