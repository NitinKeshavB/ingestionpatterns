<#
.SYNOPSIS
    One-shot Windows bootstrap for platform-governance-observability local dev.

.DESCRIPTION
    Assumes Chocolatey is ALREADY installed (corporate IT provisions it). Installs
    git + make + uv, then hands off to `make setup`.

    Install the Databricks CLI separately (corporate packaging varies), then:
        databricks auth login

    Day-to-day: Git Bash -> `make ci` (offline) / `make validate` (when authed).

.NOTES
    Run from an ELEVATED PowerShell (Run as administrator), from the bundle directory:

        powershell -ExecutionPolicy Bypass -File scripts\bootstrap.ps1
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'

$chocoCmd = Get-Command choco -ErrorAction SilentlyContinue
if (-not $chocoCmd) {
    $defaultChoco = Join-Path $env:ProgramData 'chocolatey\bin\choco.exe'
    if (Test-Path $defaultChoco) {
        $env:Path = "$env:Path;$($env:ProgramData)\chocolatey\bin"
        $chocoCmd = Get-Command choco -ErrorAction SilentlyContinue
    }
}

if (-not $chocoCmd) {
    throw "Chocolatey (choco) is not on PATH. It is a corporate prerequisite - ask IT to provision it, then re-run this script."
}
Write-Host "==> Chocolatey found: $($chocoCmd.Source)" -ForegroundColor Green

Write-Host "==> Installing git + make + uv via Chocolatey..." -ForegroundColor Cyan
choco install -y git make uv

Import-Module "$env:ChocolateyInstall\helpers\chocolateyProfile.psm1" -ErrorAction SilentlyContinue
if (Get-Command refreshenv -ErrorAction SilentlyContinue) { refreshenv }

$bash = Join-Path $env:ProgramFiles 'Git\bin\bash.exe'
if (-not (Test-Path $bash)) { $bash = 'bash' }

$repo = Split-Path -Parent $PSScriptRoot
$repoBash = $repo -replace '\\', '/'

Write-Host "==> Running 'make setup' in Git Bash ($repoBash)..." -ForegroundColor Cyan
& $bash -lc "cd '$repoBash' && make setup"

Write-Host "==> Bootstrap complete. Day-to-day: open Git Bash and run 'make ci'." -ForegroundColor Green
Write-Host "==> Install/configure the Databricks CLI, then: databricks auth login && make validate" -ForegroundColor Green
