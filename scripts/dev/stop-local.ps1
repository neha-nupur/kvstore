<#
.SYNOPSIS
Stops only the KVStore local processes previously recorded by start-local.ps1,
preserving all data directories, WALs, snapshots, and databases.
#>
[CmdletBinding()]
param(
    [string]$RuntimeRoot = (Join-Path $env:LOCALAPPDATA "kvstore-enterprise")
)

$ErrorActionPreference = "Continue"
$PidsFile = Join-Path $RuntimeRoot "pids.json"
if (-not (Test-Path $PidsFile)) {
    Write-Host "No tracked local PID file found at $PidsFile."
    exit 0
}

$data = Get-Content $PidsFile -Raw | ConvertFrom-Json
$order = @("frontend", "kvcontrol", "gateway", "node3", "node2", "node1")
foreach ($svc in $order) {
    $pidVal = $data.$svc
    if (-not $pidVal) { continue }
    $proc = Get-Process -Id $pidVal -ErrorAction SilentlyContinue
    if ($proc) {
        Write-Host "Stopping $svc (PID $pidVal)..."
        if ($svc -eq "frontend") {
            # Terminate cmd/node child tree started via npm.cmd
            & taskkill /PID $pidVal /T /F | Out-Null
        } else {
            Stop-Process -Id $pidVal -Force -ErrorAction SilentlyContinue
        }
    }
}
Remove-Item -Force $PidsFile -ErrorAction SilentlyContinue
Write-Host "Tracked KVStore Enterprise processes stopped. Persistent data preserved under $RuntimeRoot."
