@echo off
cd /d "%~dp0"
docker compose --profile research stop research
echo Da tat container research.
timeout /t 3 >nul
