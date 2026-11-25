@echo off
setlocal
set "AI_NEWS_BOT_LAUNCHER=%~f0"
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -NonInteractive -Command "$source = Get-Content -LiteralPath $env:AI_NEWS_BOT_LAUNCHER -Raw -Encoding UTF8; $body = [regex]::Match($source, '(?ms)^# POWERSHELL-START\r?\n(.*)\z'); if (-not $body.Success) { throw 'Launcher script is missing.' }; & ([scriptblock]::Create($body.Groups[1].Value))"
if errorlevel 1 (
    echo.
    pause
    exit /b 1
)
exit /b 0

# POWERSHELL-START
$ErrorActionPreference = 'Stop'
$project = Join-Path $env:USERPROFILE 'Desktop\爬数据脚本\ai_news_bot'
$python = Join-Path $env:USERPROFILE '.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe'
$port = 8000
$url = "http://127.0.0.1:$port"

function Test-BackendReady {
    try {
        $spec = Invoke-RestMethod -Uri "$url/openapi.json" -UseBasicParsing -TimeoutSec 2
        return ($spec.info.title -eq 'AI News Bot Backend' -and $null -ne $spec.paths.'/api/runs')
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

    $edge = @(${env:ProgramFiles(x86)}, $env:ProgramFiles, $env:LOCALAPPDATA) |
        Where-Object { $_ } |
        ForEach-Object { Join-Path $_ 'Microsoft\Edge\Application\msedge.exe' } |
        Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } |
        Select-Object -First 1
    if (!$edge) { throw 'Microsoft Edge was not found.' }

    $backendReady = Test-BackendReady
    if (!$backendReady) {
        if (Test-PortInUse) { throw "Port $port is already in use by another service." }
        if (!(Test-Path -LiteralPath (Join-Path $project 'app.py') -PathType Leaf)) {
            throw "AI News Bot source was not found at $project"
        }
        if (!(Test-Path -LiteralPath $python -PathType Leaf)) {
            throw "The existing Python 3.12 runtime was not found at $python"
        }
        if (!(Test-Path -LiteralPath (Join-Path $project '.venv312\Lib\site-packages\uvicorn') -PathType Container)) {
            throw 'The original Python 3.12 dependencies are missing from .venv312.'
        }

        $logs = Join-Path $project 'logs'
        [void][IO.Directory]::CreateDirectory($logs)
        $outputLog = Join-Path $logs 'edge-backend.log'
        $errorLog = Join-Path $logs 'edge-backend-error.log'
        $env:LITELLM_LOCAL_MODEL_COST_MAP = 'True'
        $env:LITELLM_TELEMETRY = 'False'
        # Use the working 3.12 interpreter with the project's existing 3.12 packages.
        $code = "import os, sys; root = os.getcwd(); sys.path[:0] = [root, os.path.join(root, '.venv312', 'Lib', 'site-packages')]; import uvicorn; uvicorn.run('app:app', host='127.0.0.1', port=$port, log_level='info')"
        $arguments = '-I -S -B -u -X utf8 -c "' + $code + '"'
        Write-Host 'Starting AI News Bot backend...'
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

    Write-Host "Backend is ready. Opening Microsoft Edge at $url/"
    Start-Process -FilePath $edge -ArgumentList @('--new-tab', "$url/")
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
