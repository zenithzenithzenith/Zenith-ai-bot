@echo off
chcp 65001 >nul 2>&1
title AI News Bot - Build EXE
cd /d %~dp0

echo ========================================
echo   AI News Bot - Build Desktop EXE
echo ========================================
echo.

REM Check Python (must use 3.12 venv — pywebview doesn't support 3.14)
set "PYTHON=.venv312\Scripts\python.exe"
if not exist "%PYTHON%" (
    echo [ERROR] .venv312 not found. Run: py -3.12 -m venv .venv312 ^&^& .venv312\Scripts\pip install -r requirements.txt pyinstaller --index-url https://pypi.org/simple/
    pause
    exit /b 1
)

REM Verify pyinstaller is installed
echo [1/5] Verifying build environment...
"%PYTHON%" -c "import PyInstaller, webview; print('OK')" 2>nul
if errorlevel 1 (
    echo [ERROR] PyInstaller or pywebview not found in .venv312
    pause
    exit /b 1
)
echo Done.
echo.

REM Clean previous build
echo [2/5] Cleaning previous build...
if exist build rmdir /s /q build
if exist dist rmdir /s /q dist
if exist ai_news_bot.spec del /f ai_news_bot.spec
echo Done.
echo.

REM Run PyInstaller (with app.ico icon)
echo [3/5] Running PyInstaller...
"%PYTHON%" -m PyInstaller ^
    --noconfirm ^
    --onedir ^
    --windowed ^
    --name "AI_News_Bot" ^
    --icon "app.ico" ^
    --hidden-import "uvicorn.logging" ^
    --hidden-import "uvicorn.protocols.http.auto" ^
    --hidden-import "uvicorn.protocols.websockets.auto" ^
    --hidden-import "uvicorn.lifespan.on" ^
    --hidden-import "litellm" ^
    --hidden-import "apscheduler.schedulers.asyncio" ^
    --hidden-import "apscheduler.triggers.cron" ^
    --hidden-import "apscheduler.triggers.interval" ^
    --collect-submodules "litellm" ^
    --collect-data "litellm" ^
    --collect-all "tiktoken" ^
    --collect-submodules "tiktoken_ext" ^
    --collect-data "tiktoken_ext" ^
    --hidden-import "tiktoken_ext" ^
    --hidden-import "tiktoken_ext.openai_public" ^
    --exclude-module "playwright" ^
    --exclude-module "scrapling" ^
    --exclude-module "ddgs" ^
    --exclude-module "duckduckgo_search" ^
    --exclude-module "tencentcloud" ^
    --exclude-module "pytest" ^
    --exclude-module "IPython" ^
    --exclude-module "jupyter" ^
    --exclude-module "matplotlib" ^
    --exclude-module "PIL" ^
    --exclude-module "numpy" ^
    --exclude-module "pandas" ^
    main.py

if errorlevel 1 (
    echo.
    echo [ERROR] PyInstaller build failed.
    pause
    exit /b 1
)
echo Done.
echo.

REM Copy static resources to dist
echo [4/5] Copying static resources...
set "DIST=dist\AI_News_Bot"

copy /Y dashboard.html "%DIST%\" >nul
copy /Y login.html "%DIST%\" >nul
copy /Y feeds.json "%DIST%\" >nul
copy /Y filter_config.json "%DIST%\" >nul
copy /Y channels_config.json "%DIST%\" >nul
copy /Y scheduler_config.json "%DIST%\" >nul
copy /Y feed_groups.json "%DIST%\" >nul
copy /Y .env.example "%DIST%\.env" >nul
copy /Y requirements.txt "%DIST%\" >nul
copy /Y start.bat "%DIST%\" >nul
copy /Y update.bat "%DIST%\" >nul

xcopy /E /I /Y vendor "%DIST%\vendor" >nul
xcopy /E /I /Y photo "%DIST%\photo" >nul

if not exist "%DIST%\logs" mkdir "%DIST%\logs"

echo Done.
echo.

REM Generate activation code (fresh database + txt file)
echo [5/5] Generating activation code...
python gen_activation.py "%DIST%"
if errorlevel 1 (
    echo [ERROR] Activation code generation failed!
    pause
    exit /b 1
)
echo Done.
echo.

REM Calculate size
echo ========================================
echo   Build Complete!
echo ========================================
echo Output: %DIST%
echo.
echo You can now run: dist\AI_News_Bot\AI_News_Bot.exe
echo Activation code: see dist\AI_News_Bot\activation_code.txt
echo.
pause
