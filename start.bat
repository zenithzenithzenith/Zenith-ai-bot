@echo off
setlocal
chcp 65001 >nul 2>&1
title AI News Bot
cd /d "%~dp0"
if not exist "logs" mkdir "logs"

set "PORT=8000"
set "URL=http://127.0.0.1:%PORT%"

if not exist "app.py" (
    if exist "%~dp0AI_News_Bot.exe" (
        echo [提示] 当前为打包版目录，正在启动 AI_News_Bot.exe ...
        start "" "%~dp0AI_News_Bot.exe"
        exit /b 0
    )
    echo [错误] 未找到 app.py，请确认脚本位于项目根目录。
    pause
    exit /b 1
)

REM 1. 检查后端是否已在运行，或端口是否被占用
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -NonInteractive -InputFormat None -Command "$ErrorActionPreference='SilentlyContinue'; try { $r=[System.Net.HttpWebRequest]::Create('%URL%/openapi.json'); $r.Timeout=1500; $r.Proxy=$null; $resp=$r.GetResponse(); $sr=[IO.StreamReader]::new($resp.GetResponseStream(),[Text.Encoding]::UTF8); $j=$sr.ReadToEnd()|ConvertFrom-Json; $sr.Dispose(); $resp.Dispose(); if($j.info.title -eq 'AI News Bot Backend'){exit 10}; exit 11 } catch {}; try { $c=[Net.Sockets.TcpClient]::new(); $c.Connect('127.0.0.1',%PORT%); $c.Dispose(); exit 11 } catch { exit 0 }"
set "PORT_STATUS=%errorlevel%"
if "%PORT_STATUS%"=="10" (
    echo [提示] 后端服务已在运行: %URL%/
    start "" "%URL%/"
    pause
    exit /b 0
)
if "%PORT_STATUS%"=="11" (
    echo [错误] %PORT% 端口已被其他程序占用，请先关闭占用程序后再重试。
    pause
    exit /b 1
)

REM 2. 按优先级查找可用的 Python（.venv -> .venv312 -> 系统 python）
set "PYTHON="
call :try_python ".venv\Scripts\python.exe"
if not defined PYTHON call :try_python ".venv312\Scripts\python.exe"
if not defined PYTHON call :try_sys_python

if not defined PYTHON (
    if exist "%~dp0AI_News_Bot.exe" (
        echo [提示] 未找到可用 Python 环境，正在启动 AI_News_Bot.exe ...
        start "" "%~dp0AI_News_Bot.exe"
        exit /b 0
    )
    echo [错误] 未找到可用的 Python 环境（需包含 uvicorn 和 fastapi）。
    echo 请检查 .venv 或 .venv312 目录是否完整。
    pause
    exit /b 1
)

set "LITELLM_LOCAL_MODEL_COST_MAP=True"
set "LITELLM_TELEMETRY=False"
set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"

echo ========================================
echo   AI News Bot 正在启动
echo ========================================
echo Python  : %PYTHON%
echo 访问地址: %URL%/
echo 运行日志: logs\agent.log
echo 按 Ctrl+C 可停止服务
echo.

REM 3. 后台等待后端就绪后自动打开浏览器
start "" /b "%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -NonInteractive -InputFormat None -Command "$deadline=[DateTime]::UtcNow.AddSeconds(30); while([DateTime]::UtcNow -lt $deadline){ try { $r=[System.Net.HttpWebRequest]::Create('%URL%/openapi.json'); $r.Timeout=1000; $r.Proxy=$null; $resp=$r.GetResponse(); $sr=[IO.StreamReader]::new($resp.GetResponseStream(),[Text.Encoding]::UTF8); $j=$sr.ReadToEnd()|ConvertFrom-Json; $sr.Dispose(); $resp.Dispose(); if($j.info.title -eq 'AI News Bot Backend'){ Start-Process '%URL%/'; break } } catch {}; Start-Sleep -Milliseconds 400 }"

"%PYTHON%" -u -X utf8 -m uvicorn app:app --host 127.0.0.1 --port %PORT% --log-level info
set "EXIT_CODE=%errorlevel%"
if not "%EXIT_CODE%"=="0" (
    echo.
    echo [错误] 服务异常退出（退出码 %EXIT_CODE%），请检查上方报错或 logs\agent.log
    pause
    exit /b %EXIT_CODE%
)
exit /b 0

:try_python
if exist "%~1" (
    "%~1" -c "import uvicorn, fastapi" >nul 2>&1
    if not errorlevel 1 set "PYTHON=%~1"
)
exit /b 0

:try_sys_python
where python >nul 2>&1
if not errorlevel 1 (
    python -c "import uvicorn, fastapi" >nul 2>&1
    if not errorlevel 1 set "PYTHON=python"
)
exit /b 0
