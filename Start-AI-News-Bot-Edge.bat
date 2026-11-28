@echo off
setlocal
chcp 65001 >nul 2>&1
title AI News Bot - Edge Launcher
set "AI_NEWS_BOT_LAUNCHER=%~f0"
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -NonInteractive -InputFormat None -Command "$source = Get-Content -LiteralPath $env:AI_NEWS_BOT_LAUNCHER -Raw -Encoding UTF8; $body = [regex]::Match($source, '(?ms)^# POWERSHELL-START\r?\n(.*)\z'); if (-not $body.Success) { throw 'Launcher script is missing.' }; & ([scriptblock]::Create($body.Groups[1].Value))"
if errorlevel 1 (
    echo.
    pause
    exit /b 1
)
exit /b 0

# POWERSHELL-START
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

$project = Split-Path -Parent $env:AI_NEWS_BOT_LAUNCHER
$port = 8000
$url = "http://127.0.0.1:$port"

function Test-BackendReady {
    try {
        $req = [System.Net.HttpWebRequest]::Create("$url/openapi.json")
        $req.Method = 'GET'
        $req.Timeout = 2000
        $req.ReadWriteTimeout = 2000
        $req.Proxy = $null
        $resp = $req.GetResponse()
        try {
            $reader = [System.IO.StreamReader]::new($resp.GetResponseStream(), [System.Text.Encoding]::UTF8)
            try {
                $spec = $reader.ReadToEnd() | ConvertFrom-Json
                return ($spec.info.title -eq 'AI News Bot Backend' -and $null -ne $spec.paths.'/api/runs')
            } finally {
                $reader.Dispose()
            }
        } finally {
            $resp.Dispose()
        }
    } catch {
        return $false
    }
}

function Test-PortInUse {
    $client = [System.Net.Sockets.TcpClient]::new()
    try {
        $client.Connect('127.0.0.1', $port)
        return $true
    } catch [System.Net.Sockets.SocketException] {
        return $false
    } finally {
        $client.Dispose()
    }
}

function Find-EdgeExecutable {
    $candidates = @(
        ${env:ProgramFiles(x86)},
        $env:ProgramFiles,
        $env:LOCALAPPDATA
    ) | Where-Object { $_ } | ForEach-Object { Join-Path $_ 'Microsoft\Edge\Application\msedge.exe' }

    foreach ($path in $candidates) {
        if (Test-Path -LiteralPath $path -PathType Leaf) {
            return $path
        }
    }

    foreach ($regPath in @(
        'HKLM:\SOFTWARE\Microsoft\Windows\CurrentVersion\App Paths\msedge.exe',
        'HKCU:\SOFTWARE\Microsoft\Windows\CurrentVersion\App Paths\msedge.exe'
    )) {
        try {
            $item = Get-ItemProperty -LiteralPath $regPath -ErrorAction Stop
            if ($item.'(default)' -and (Test-Path -LiteralPath $item.'(default)' -PathType Leaf)) {
                return $item.'(default)'
            }
        } catch {
        }
    }
    return $null
}

function Find-PythonExecutable {
    param([string]$ProjectDir)

    $candidates = [System.Collections.Generic.List[string]]::new()
    foreach ($rel in @('.venv\Scripts\python.exe', '.venv312\Scripts\python.exe')) {
        $p = Join-Path $ProjectDir $rel
        if (Test-Path -LiteralPath $p -PathType Leaf) {
            $candidates.Add($p)
        }
    }

    $cmd = Get-Command python -ErrorAction SilentlyContinue
    if ($cmd -and $cmd.Source -and (Test-Path -LiteralPath $cmd.Source -PathType Leaf)) {
        $candidates.Add($cmd.Source)
    }

    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        foreach ($candidate in $candidates) {
            try {
                & $candidate -c "import uvicorn, fastapi" *> $null
                if ($LASTEXITCODE -eq 0) {
                    return $candidate
                }
            } catch {
            }
        }
    } finally {
        $ErrorActionPreference = $prevEAP
    }
    return $null
}

$mutex = [System.Threading.Mutex]::new($false, "Local\AI-News-Bot-Edge-$port")
$lockHeld = $false
$backendReady = $false
$backend = $null
try {
    try {
        $lockHeld = $mutex.WaitOne([TimeSpan]::FromSeconds(100))
    } catch [System.Threading.AbandonedMutexException] {
        $lockHeld = $true
    }
    if (!$lockHeld) { throw 'Another launch is still in progress. Try again when it finishes.' }

    $edge = Find-EdgeExecutable
    $backendReady = Test-BackendReady
    if (!$backendReady) {
        if (Test-PortInUse) { throw "Port $port is already in use by another service." }
        if (!$project -or !(Test-Path -LiteralPath (Join-Path $project 'app.py') -PathType Leaf)) {
            throw "AI News Bot source (app.py) was not found at $project"
        }

        $python = Find-PythonExecutable -ProjectDir $project
        if (!$python) {
            throw "No usable Python environment with uvicorn and fastapi was found in $project (.venv or .venv312)."
        }

        $logs = Join-Path $project 'logs'
        [void][IO.Directory]::CreateDirectory($logs)
        $outputLog = Join-Path $logs 'edge-backend.log'
        $errorLog = Join-Path $logs 'edge-backend-error.log'
        $env:LITELLM_LOCAL_MODEL_COST_MAP = 'True'
        $env:LITELLM_TELEMETRY = 'False'
        $env:PYTHONUTF8 = '1'
        $env:PYTHONIOENCODING = 'utf-8'

        $arguments = @('-u', '-X', 'utf8', '-m', 'uvicorn', 'app:app', '--host', '127.0.0.1', '--port', "$port", '--log-level', 'info')
        Write-Host "Starting AI News Bot backend ($python)..."
        $backend = Start-Process -FilePath $python -ArgumentList $arguments -WorkingDirectory $project `
            -WindowStyle Hidden -RedirectStandardOutput $outputLog -RedirectStandardError $errorLog -PassThru

        $deadline = [DateTime]::UtcNow.AddSeconds(60)
        do {
            if ($backend.HasExited) { throw "Backend exited with code $($backend.ExitCode). See $errorLog" }
            $backendReady = Test-BackendReady
            if ($backendReady) { break }
            Start-Sleep -Milliseconds 400
        } while ([DateTime]::UtcNow -lt $deadline)
        if (!$backendReady) { throw "Backend did not become ready in 60 seconds. See $errorLog" }
    }

    if ($edge) {
        Write-Host "Backend is ready. Opening Microsoft Edge at $url/"
        Start-Process -FilePath $edge -ArgumentList @('--new-tab', "$url/")
    } else {
        Write-Host "Backend is ready. Microsoft Edge was not found; opening default browser at $url/"
        Start-Process -FilePath "$url/"
    }
} catch {
    if ($backend -and !$backendReady -and !$backend.HasExited) {
        Stop-Process -Id $backend.Id -ErrorAction SilentlyContinue
    }
    [Console]::Error.WriteLine($_.Exception.Message)
    exit 1
} finally {
    if ($lockHeld) { $mutex.ReleaseMutex() }
    $mutex.Dispose()
}
