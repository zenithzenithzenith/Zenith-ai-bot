@echo off
chcp 65001 >nul 2>&1
title AI News Bot - Make Release
cd /d %~dp0

echo ========================================
echo   AI News Bot - Make Release Package
echo ========================================
echo.

python _pack_release.py
if errorlevel 1 (
    echo.
    echo [ERROR] Pack failed.
    pause
    exit /b 1
)

echo.
echo Release package: ai_news_bot_release.zip
echo.
pause
