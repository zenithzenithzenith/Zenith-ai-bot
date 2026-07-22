@echo off
title Zenith AI Bot Service
cd /d "%~dp0"
echo ========================================
echo   Zenith AI Bot - Backend Server
echo ========================================
echo.
if not exist ".env" (
    echo [INFO] 首次运行，未检测到 .env 配置文件，正在启动配置向导...
    echo.
    if exist ".venv\Scripts\python.exe" (
        ".venv\Scripts\python.exe" setup_wizard.py
    ) else (
        python setup_wizard.py
    )
    echo.
)
echo [INFO] Starting service...
echo [INFO] Please open in your browser: http://localhost:8765/
echo [INFO] To stop the service, close this window.
echo.

if exist ".venv\Scripts\python.exe" (
    ".venv\Scripts\python.exe" agent.py
) else (
    python agent.py
)

echo.
echo [INFO] Service stopped.
pause
