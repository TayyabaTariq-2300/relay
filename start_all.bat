@echo off
REM Starts the whole demo on one computer: 3 servers, the dashboard, and 3 chat clients.
cd /d "%~dp0"
REM First stop anything still running from last time (so this also works as RESTART).
call stop_all.bat
timeout /t 1 /nobreak >nul
start "Server S1" cmd /k python server.py S1
start "Server S2" cmd /k python server.py S2
start "Server S3" cmd /k python server.py S3
timeout /t 3 /nobreak >nul
start "Network dashboard" cmd /k python monitor.py
timeout /t 1 /nobreak >nul
start http://localhost:8080
start "Client 1" cmd /k python client.py
timeout /t 1 /nobreak >nul
start "Client 2" cmd /k python client.py
timeout /t 1 /nobreak >nul
start "Client 3" cmd /k python client.py
echo.
echo ============================================================
echo  Everything started. Dashboard: http://localhost:8080
echo.
echo  To chat from a SECOND laptop, run join_other_laptop.bat there
echo  and type this laptop's IP address (one of these):
ipconfig | findstr /c:"IPv4"
echo ============================================================
pause
