@echo off
chcp 65001 >nul
cd /d D:\open-xiaoai
set PYTHONUNBUFFERED=1
D:\open-xiaoai\examples\xiaozhi\.venv\Scripts\python.exe D:\open-xiaoai\doubao_server.py
pause
