@echo off
REM Stops every server, the dashboard and every chat client of this project.
echo Stopping servers, dashboard and clients...
powershell -NoProfile -Command "Get-CimInstance Win32_Process | Where-Object { $_.Name -eq 'python.exe' -and $_.CommandLine -match 'server\.py|monitor\.py|client\.py' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }"
echo Done.
