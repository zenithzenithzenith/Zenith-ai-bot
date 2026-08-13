@echo off
chcp 65001 >nul 2>&1
title AI 新闻机器人 - 更新程序
cd /d %~dp0

echo ========================================
echo   AI 新闻机器人 - 自动更新
echo ========================================
echo.

REM 检查是否有 URL 参数
if "%~1"=="" (
    echo 用法：将更新包 zip 文件拖到本脚本上
    echo.
    echo 或者手动下载更新包后，解压覆盖到当前目录即可。
    echo.
    pause
    exit /b
)

echo 更新包: %~1
echo 目标目录: %~dp0
echo.
echo 即将解压覆盖代码文件（用户数据不会被删除）...
echo.
pause

REM 用 Python 解压，避免中文路径问题
REM Use venv python if available, fallback to system python
set "PYTHON=.venv\Scripts\python.exe"
if not exist "%PYTHON%" set "PYTHON=python"

%PYTHON% -c "import zipfile,sys; z=zipfile.ZipFile(sys.argv[1]); z.extractall(sys.argv[2]); z.close(); print('解压完成')" "%~1" "%~dp0"

if errorlevel 1 (
    echo.
    echo [错误] 解压失败，请检查更新包是否完整。
    pause
    exit /b
)

echo.
echo ========================================
echo   更新完成！请重新启动程序。
echo ========================================
pause
