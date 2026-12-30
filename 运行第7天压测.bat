@echo off
cd /d D:\bigdata-log-storage
if exist docs\evidence\day07\benchmark_exit_code.txt del docs\evidence\day07\benchmark_exit_code.txt
.\.venv\Scripts\python.exe -u .\scripts\benchmark_day7.py > docs\evidence\day07\benchmark_console.log 2>&1
echo %errorlevel% > docs\evidence\day07\benchmark_exit_code.txt
