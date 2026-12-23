<#
.SYNOPSIS
Starts the complete KVStore Enterprise local Windows development stack without
touching repository root binaries, data1-data3, or external databases.
#>
[CmdletBinding()]
param(
    [switch]$SkipBuild,
    [string]$RuntimeRoot = (Join-Path $env:LOCALAPPDATA "kvstore-enterprise")
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$BinDir = Join-Path $RuntimeRoot "bin"
$LogDir = Join-Path $RuntimeRoot "logs"
$DataDir = Join-Path $RuntimeRoot "data"
$BackupDir = Join-Path $RuntimeRoot "backups"
$PidsFile = Join-Path $RuntimeRoot "pids.json"
$EnvFile = Join-Path $RuntimeRoot "dev.env"

New-Item -ItemType Directory -Force -Path $RuntimeRoot, $BinDir, $LogDir, $BackupDir, `
    (Join-Path $DataDir "node1"), (Join-Path $DataDir "node2"), (Join-Path $DataDir "node3"), (Join-Path $DataDir "gateway") | Out-Null

function New-RandomHex([int]$ByteLen) {
    $bytes = New-Object byte[] $ByteLen
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    $rng.GetBytes($bytes)
    $rng.Dispose()
    return ($bytes | ForEach-Object { $_.ToString("x2") }) -join ""
}

function Ensure-DevEnv {
    if (-not (Test-Path $EnvFile)) {
        $lines = @(
            "KVCONTROL_JWT_SECRET=$(New-RandomHex 32)",
            "KVCONTROL_MFA_ENC_KEY=$(New-RandomHex 32)",
            "KVCONTROL_BACKUP_KEY_HEX=$(New-RandomHex 32)",
            "KVNODE_ADMIN_SECRET=$(New-RandomHex 32)",
            "KVNODE_CLIENT_AUTH_SECRET=$(New-RandomHex 32)"
        )
        Set-Content -Path $EnvFile -Value $lines -Encoding ASCII
    }
    $map = @{}
    foreach ($line in Get-Content $EnvFile) {
        if ($line -match '^\s*([^#=]+?)=(.+)$') {
            $map[$matches[1].Trim()] = $matches[2].Trim()
        }
    }
    return $map
}

function Test-PortInUse([int]$Port) {
    $c = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
    return ($null -ne $c)
}

function ConvertTo-Base64Url([byte[]]$Bytes) {
    return [Convert]::ToBase64String($Bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
}

function New-DataPlaneClientToken([string]$Secret, [string[]]$Scopes, [int]$TtlSec = 300) {
    $utf8 = [System.Text.Encoding]::UTF8
    $hKey = New-Object System.Security.Cryptography.HMACSHA256 (,($utf8.GetBytes($Secret)))
    try {
        $subkey = $hKey.ComputeHash($utf8.GetBytes("kvstore-dpauth-key-v1:v1"))
    } finally {
        $hKey.Dispose()
    }
    $now = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    $claims = [ordered]@{
        jti = "kvc_local_" + (New-RandomHex 8)
        kid = "v1"
        iss = "kvstore-dp"
        sub = "local-dev-healthcheck"
        scp = @($Scopes | Sort-Object -Unique)
        iat = $now
        nbf = $now
        exp = ($now + $TtlSec)
    }
    $payloadJson = $claims | ConvertTo-Json -Compress
    $signingInput = "kvc1." + (ConvertTo-Base64Url ($utf8.GetBytes($payloadJson)))
    $hSig = New-Object System.Security.Cryptography.HMACSHA256 (,$subkey)
    try {
        $sig = $hSig.ComputeHash($utf8.GetBytes($signingInput))
    } finally {
        $hSig.Dispose()
    }
    return $signingInput + "." + (ConvertTo-Base64Url $sig)
}

function Wait-HttpOk([string]$Url, [int]$TimeoutSec = 30, [hashtable]$Headers = $null) {
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        try {
            $params = @{ Uri = $Url; UseBasicParsing = $true; TimeoutSec = 3 }
            if ($Headers) { $params["Headers"] = $Headers }
            $resp = Invoke-WebRequest @params
            if ($resp.StatusCode -ge 200 -and $resp.StatusCode -lt 300) {
                return $true
            }
        } catch {
            Start-Sleep -Milliseconds 400
        }
    }
    return $false
}

if (Test-Path $PidsFile) {
    $existing = Get-Content $PidsFile -Raw | ConvertFrom-Json
    $alive = @()
    foreach ($prop in $existing.PSObject.Properties) {
        if ($prop.Value -and (Get-Process -Id $prop.Value -ErrorAction SilentlyContinue)) {
            $alive += "$($prop.Name)=$($prop.Value)"
        }
    }
    if ($alive.Count -gt 0) {
        Write-Error "KVStore local services already appear running ($($alive -join ', ')). Run scripts/dev/stop-local.ps1 first."
    }
    Remove-Item -Force $PidsFile -ErrorAction SilentlyContinue
}

$Ports = @(
    @{ Name = "raft_node1_tcp"; Port = 9101 },
    @{ Name = "raft_node2_tcp"; Port = 9102 },
    @{ Name = "raft_node3_tcp"; Port = 9103 },
    @{ Name = "kvnode1_http"; Port = 8081 },
    @{ Name = "kvnode2_http"; Port = 8082 },
    @{ Name = "kvnode3_http"; Port = 8083 },
    @{ Name = "kvgateway_http"; Port = 8090 },
    @{ Name = "kvcontrol_http"; Port = 8095 },
    @{ Name = "web_vite"; Port = 5173 }
)
foreach ($p in $Ports) {
    if (Test-PortInUse $p.Port) {
        Write-Error "Port $($p.Port) required for $($p.Name) is already in use by another process. Stop that process or adjust port configuration."
    }
}

$Secrets = Ensure-DevEnv

if (-not $SkipBuild) {
    Write-Host "Building Phase 12/13 binaries into $BinDir ..."
    if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
        if (Test-Path "C:\Program Files\Go\bin\go.exe") {
            $env:PATH = "C:\Program Files\Go\bin;$env:PATH"
        } else {
            Write-Error "Go toolchain not found in PATH."
        }
    }
    Push-Location $RepoRoot
    try {
        & go build -o (Join-Path $BinDir "kvnode.exe") ./cmd/kvnode
        if ($LASTEXITCODE -ne 0) { throw "kvnode build failed" }
        & go build -o (Join-Path $BinDir "kvgateway.exe") ./cmd/kvgateway
        if ($LASTEXITCODE -ne 0) { throw "kvgateway build failed" }
        & go build -o (Join-Path $BinDir "kvcontrol.exe") ./cmd/kvcontrol
        if ($LASTEXITCODE -ne 0) { throw "kvcontrol build failed" }
        & go build -o (Join-Path $BinDir "kvctl.exe") ./cmd/kvctl
        if ($LASTEXITCODE -ne 0) { throw "kvctl build failed" }
    } finally {
        Pop-Location
    }
}

$env:KVNODE_ADMIN_SECRET = $Secrets["KVNODE_ADMIN_SECRET"]
$env:KVNODE_CLIENT_AUTH_SECRET = $Secrets["KVNODE_CLIENT_AUTH_SECRET"]
$env:KVGATEWAY_ADMIN_SECRET = $Secrets["KVNODE_ADMIN_SECRET"]
$env:KVGATEWAY_CLIENT_AUTH_SECRET = $Secrets["KVNODE_CLIENT_AUTH_SECRET"]
$env:KVCONTROL_DEV_MODE = "true"
$env:KVCONTROL_LISTEN = "127.0.0.1:8095"
$env:KVCONTROL_DB_DRIVER = "sqlite"
$env:KVCONTROL_DB_DSN = (Join-Path $RuntimeRoot "controlplane.db")
$env:KVCONTROL_JWT_SECRET = $Secrets["KVCONTROL_JWT_SECRET"]
$env:KVCONTROL_MFA_ENC_KEY = $Secrets["KVCONTROL_MFA_ENC_KEY"]
$env:KVCONTROL_BACKUP_KEY_HEX = $Secrets["KVCONTROL_BACKUP_KEY_HEX"]
$env:KVCONTROL_BACKUP_STORAGE_DIR = $BackupDir
$env:KVCONTROL_DATAPLANE_ALLOW_LOOPBACK = "true"
$env:KVCONTROL_DATAPLANE_ADMIN_SECRET = $Secrets["KVNODE_ADMIN_SECRET"]
$env:KVCONTROL_DATAPLANE_CLIENT_SECRET = $Secrets["KVNODE_CLIENT_AUTH_SECRET"]
$env:KVCONTROL_CORS_ORIGINS = "http://localhost:5173,http://127.0.0.1:5173"
$env:KVCONTROL_WEB_DIST = (Join-Path $RepoRoot "web\dist")

$Peers = "1=127.0.0.1:9101,2=127.0.0.1:9102,3=127.0.0.1:9103"
$PeerHTTP = "1=127.0.0.1:8081,2=127.0.0.1:8082,3=127.0.0.1:8083"
$Pids = [ordered]@{}

try {
    # 1. Start Data Plane Raft cluster (nodes 1, 2, 3)
    foreach ($i in 1..3) {
        $tcpPort = 9100 + $i
        $httpPort = 8080 + $i
        $nodeArgs = @(
            "-id=$i",
            "-listen=127.0.0.1:$tcpPort",
            "-peers=$Peers",
            "-peer-http=$PeerHTTP",
            "-http-listen=127.0.0.1:$httpPort",
            "-data=$(Join-Path $DataDir "node$i")",
            "-env=development",
            "-shutdown-transfer-leadership=true"
        )
        $proc = Start-Process -FilePath (Join-Path $BinDir "kvnode.exe") -ArgumentList $nodeArgs `
            -WorkingDirectory $RuntimeRoot -WindowStyle Hidden -PassThru `
            -RedirectStandardOutput (Join-Path $LogDir "node$i.out.log") `
            -RedirectStandardError (Join-Path $LogDir "node$i.err.log")
        $Pids["node$i"] = $proc.Id
    }

    $dpToken = New-DataPlaneClientToken -Secret $Secrets["KVNODE_CLIENT_AUTH_SECRET"] -Scopes @("status:read", "metrics:read")
    $dpHeaders = @{ Authorization = "Bearer $dpToken" }

    foreach ($i in 1..3) {
        $dashUrl = "http://127.0.0.1:$(8080 + $i)/dashboard"
        if (-not (Wait-HttpOk $dashUrl 25)) {
            throw "Data Plane node$i dashboard check failed at $dashUrl. See $LogDir\node$i.err.log"
        }
        $url = "http://127.0.0.1:$(8080 + $i)/api/v1/status"
        if (-not (Wait-HttpOk $url 25 $dpHeaders)) {
            throw "Data Plane node$i failed authenticated status check at $url. See $LogDir\node$i.err.log"
        }
    }

    # Wait for Raft leader election across the 3 nodes
    $leaderFound = $false
    $deadline = (Get-Date).AddSeconds(20)
    while ((Get-Date) -lt $deadline) {
        try {
            $st = Invoke-RestMethod -Uri "http://127.0.0.1:8081/api/v1/status" -Headers $dpHeaders -TimeoutSec 3
            if ($st.has_leader -eq $true -and $st.leader -gt 0) {
                $leaderFound = $true
                break
            }
        } catch {}
        Start-Sleep -Milliseconds 400
    }
    if (-not $leaderFound) {
        throw "Raft cluster failed to elect a leader within 20s"
    }

    # 2. Start Gateway
    $gwArgs = @(
        "-http-listen=127.0.0.1:8090",
        "-data-dir=$(Join-Path $DataDir "gateway")",
        "-shards=shard-a=127.0.0.1:9101|127.0.0.1:9102|127.0.0.1:9103",
        "-env=development"
    )
    $gwProc = Start-Process -FilePath (Join-Path $BinDir "kvgateway.exe") -ArgumentList $gwArgs `
        -WorkingDirectory $RuntimeRoot -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput (Join-Path $LogDir "gateway.out.log") `
        -RedirectStandardError (Join-Path $LogDir "gateway.err.log")
    $Pids["gateway"] = $gwProc.Id
    if (-not (Wait-HttpOk "http://127.0.0.1:8090/api/v1/status" 20 $dpHeaders)) {
        throw "Gateway failed authenticated health check at http://127.0.0.1:8090/api/v1/status. See $LogDir\gateway.err.log"
    }

    # 3. Start Control Plane (SQLite + Intelligence + Phase 12/13 services)
    $cpProc = Start-Process -FilePath (Join-Path $BinDir "kvcontrol.exe") -ArgumentList @("-dev-mode=true") `
        -WorkingDirectory $RuntimeRoot -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput (Join-Path $LogDir "kvcontrol.out.log") `
        -RedirectStandardError (Join-Path $LogDir "kvcontrol.err.log")
    $Pids["kvcontrol"] = $cpProc.Id
    if (-not (Wait-HttpOk "http://127.0.0.1:8095/api/v2/health" 25)) {
        throw "Control Plane failed health check at http://127.0.0.1:8095/api/v2/health. See $LogDir\kvcontrol.err.log"
    }

    # 4. Start Frontend Vite server (dev server proxying /api/v2 -> 127.0.0.1:8095)
    $npmCmd = (Get-Command npm.cmd -ErrorAction Stop).Source
    $webDir = Join-Path $RepoRoot "web"
    $webProc = Start-Process -FilePath $npmCmd -ArgumentList @("run", "dev", "--", "--host", "127.0.0.1", "--port", "5173", "--strictPort") `
        -WorkingDirectory $webDir -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput (Join-Path $LogDir "web.out.log") `
        -RedirectStandardError (Join-Path $LogDir "web.err.log")
    $Pids["frontend"] = $webProc.Id
    if (-not (Wait-HttpOk "http://127.0.0.1:5173" 30)) {
        throw "Frontend Vite server failed health check at http://127.0.0.1:5173. See $LogDir\web.err.log"
    }

    $Pids | ConvertTo-Json | Set-Content -Path $PidsFile -Encoding UTF8
    Write-Host "KVStore Enterprise started successfully!"
    Write-Host "  Web Console:    http://localhost:5173 (also http://127.0.0.1:5173)"
    Write-Host "  Control Plane:  http://127.0.0.1:8095/api/v2/health"
    Write-Host "  Gateway:        http://127.0.0.1:8090/api/v1/status"
    Write-Host "  Raft Nodes:     http://127.0.0.1:8081..8083/dashboard"
    Write-Host "  Logs & DB:      $RuntimeRoot"
} catch {
    Write-Warning "Startup failed: $_"
    foreach ($k in $Pids.Keys) {
        if ($k -eq "frontend") {
            & taskkill /PID $Pids[$k] /T /F 2>$null | Out-Null
        } else {
            Stop-Process -Id $Pids[$k] -Force -ErrorAction SilentlyContinue
        }
    }
    throw
}
