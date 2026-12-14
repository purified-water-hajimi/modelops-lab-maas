@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo [ModelOps Lab] Starting MaaS Governance Platform Demo on http://127.0.0.1:8090 ...
start "" http://127.0.0.1:8090
python -m uvicorn backend.app:app --host 127.0.0.1 --port 8090
