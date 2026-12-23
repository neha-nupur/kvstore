<#
.SYNOPSIS
Reports live process status and real HTTP health endpoint checks for the local
KVStore Enterprise deployment.
#>
[CmdletBinding()]
param(
    [string]$RuntimeRoot = (Join-Path $env:LOCALAPPDATA "kvstore-enterprise")
)

$PidsFile = Join-Path $RuntimeRoot "pids.json"
$EnvFile = Join-Path $RuntimeRoot "dev.env"
$pidMap = @{}
if (Test-Path $PidsFile) {
    $obj = Get-Content $PidsFile -Raw | ConvertFrom-Json
    foreach ($p in $obj.PSObject.Properties) { $pidMap[$p.Name] = $p.Value }
}

$dpHeaders = $null
if (Test-Path $EnvFile) {
    $envMap = @{}
    foreach ($line in Get-Content $EnvFile) {
        if ($line -match '^\s*([^#=]+?)=(.+)$') { $envMap[$matches[1].Trim()] = $matches[2].Trim() }
    }
    if ($envMap.ContainsKey("KVNODE_CLIENT_AUTH_SECRET") -and $envMap["KVNODE_CLIENT_AUTH_SECRET"]) {
        $utf8 = [System.Text.Encoding]::UTF8
        $hKey = New-Object System.Security.Cryptography.HMACSHA256 (,($utf8.GetBytes($envMap["KVNODE_CLIENT_AUTH_SECRET"])))
        $subkey = $hKey.ComputeHash($utf8.GetBytes("kvstore-dpauth-key-v1:v1"))
        $hKey.Dispose()
        $now = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        $rngBytes = New-Object byte[] 8
        $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
        $rng.GetBytes($rngBytes); $rng.Dispose()
        $hex = ($rngBytes | ForEach-Object { $_.ToString("x2") }) -join ""
        $claims = [ordered]@{ jti = "kvc_status_$hex"; kid = "v1"; iss = "kvstore-dp"; sub = "local-dev-status"; scp = @("metrics:read", "status:read"); iat = $now; nbf = $now; exp = ($now + 120) } | ConvertTo-Json -Compress
        $si = "kvc1." + ([Convert]::ToBase64String($utf8.GetBytes($claims)).TrimEnd('=').Replace('+','-').Replace('/','_'))
        $hSig = New-Object System.Security.Cryptography.HMACSHA256 (,$subkey)
        $sig = $hSig.ComputeHash($utf8.GetBytes($si))
        $hSig.Dispose()
        $tok = $si + "." + ([Convert]::ToBase64String($sig).TrimEnd('=').Replace('+','-').Replace('/','_'))
        $dpHeaders = @{ Authorization = "Bearer $tok" }
    }
}

$checks = @(
    @{ Name = "frontend";  Port = 5173; Url = "http://127.0.0.1:5173/"; Auth = $false },
    @{ Name = "kvcontrol"; Port = 8095; Url = "http://127.0.0.1:8095/api/v2/health"; Auth = $false },
    @{ Name = "gateway";   Port = 8090; Url = "http://127.0.0.1:8090/api/v1/status"; Auth = $true },
    @{ Name = "node1";     Port = 8081; Url = "http://127.0.0.1:8081/api/v1/status"; Auth = $true },
    @{ Name = "node2";     Port = 8082; Url = "http://127.0.0.1:8082/api/v1/status"; Auth = $true },
    @{ Name = "node3";     Port = 8083; Url = "http://127.0.0.1:8083/api/v1/status"; Auth = $true }
)

$rows = foreach ($c in $checks) {
    $trackedPid = $pidMap[$c.Name]
    $procAlive = $false
    if ($trackedPid -and (Get-Process -Id $trackedPid -ErrorAction SilentlyContinue)) { $procAlive = $true }
    $httpStatus = "DOWN"
    $detail = ""
    try {
        $reqParams = @{ Uri = $c.Url; UseBasicParsing = $true; TimeoutSec = 3 }
        if ($c.Auth -and $dpHeaders) { $reqParams["Headers"] = $dpHeaders }
        $resp = Invoke-WebRequest @reqParams
        $httpStatus = "HTTP $($resp.StatusCode)"
        if ($c.Name -eq "kvcontrol") {
            $j = $resp.Content | ConvertFrom-Json
            $detail = "status=$($j.status) db=$($j.database.driver) migrations=$($j.database.migrations_applied)"
        } elseif ($c.Name -like "node*") {
            $j = $resp.Content | ConvertFrom-Json
            $detail = "role=$($j.role) term=$($j.term) leader=$($j.leader) commit=$($j.commit_index)"
        } elseif ($c.Name -eq "gateway") {
            $j = $resp.Content | ConvertFrom-Json
            $detail = "shards=$($j.shard_count) xtxn=$($j.cross_shard_txn_enabled)"
        } else {
            $detail = "Vite SPA reachable"
        }
    } catch {
        $detail = $_.Exception.Message
    }
    [PSCustomObject]@{
        Service    = $c.Name
        PID        = $trackedPid
        Alive      = $procAlive
        Port       = $c.Port
        HTTP       = $httpStatus
        HealthURL  = $c.Url
        Summary    = $detail
    }
}
$rows | Format-Table -AutoSize
