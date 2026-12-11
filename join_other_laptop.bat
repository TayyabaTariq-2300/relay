@echo off
REM Run this on the SECOND laptop. The servers run on the first laptop (start_all.bat).
cd /d "%~dp0"
echo.
echo  Type the IP address of the laptop that runs the servers.
echo  (On that laptop, start_all.bat shows it. Example: 192.168.43.20)
echo.
set /p SERVER_IP=Server laptop IP: 
if "%SERVER_IP%"=="" goto :eof
echo.
echo Checking the connection to %SERVER_IP% ...
powershell -NoProfile -Command "if ((Test-NetConnection %SERVER_IP% -Port 5001 -WarningAction SilentlyContinue).TcpTestSucceeded) { 'OK: servers found.' } else { 'NOT REACHABLE. Check: same Wi-Fi? start_all.bat running there? open_firewall.bat run there as admin?'; exit 1 }"
if errorlevel 1 (pause & goto :eof)
start "Network dashboard" cmd /k python monitor.py --server %SERVER_IP%
timeout /t 2 /nobreak >nul
start http://localhost:8080
start "Client 1" cmd /k python client.py --server %SERVER_IP%
timeout /t 1 /nobreak >nul
start "Client 2" cmd /k python client.py --server %SERVER_IP%
echo.
echo Started the dashboard and 2 chat windows. For one more user run:
echo     python client.py --server %SERVER_IP%
pause
