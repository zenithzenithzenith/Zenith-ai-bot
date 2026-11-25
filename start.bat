@echo off
cd /d %~dp0
if not exist logs mkdir logs

REM 优先使用 venv 内的 python，找不到则回退到系统 python
set "PYTHON=.venv\Scripts\python.exe"
if not exist "%PYTHON%" set "PYTHON=python"

%PYTHON% -m uvicorn app:app --host 0.0.0.0 --port 8000 --log-level info >> logs\app.log 2>&1
