@echo off
REM Run ONCE on the laptop that runs the servers: right-click -> Run as administrator.
REM Lets the other laptop reach the chat ports (5001-5003) and RMI ports (6001-6003).
netsh advfirewall firewall delete rule name="relay chat" >nul 2>&1
netsh advfirewall firewall add rule name="relay chat" dir=in action=allow protocol=TCP localport=5001-5003,6001-6003
if errorlevel 1 (echo FAILED. Right-click this file and choose "Run as administrator".) else (echo Done. Ports 5001-5003 and 6001-6003 are open.)
pause
