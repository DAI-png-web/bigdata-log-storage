@echo off
cd /d D:\bigdata-log-storage
.\.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8010 --workers 1 --log-level warning
pause