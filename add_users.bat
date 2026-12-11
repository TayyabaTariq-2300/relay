@echo off
REM Adds many simulated users (bots) to show load. Servers must be running.
cd /d "%~dp0"
set /p COUNT=How many users? (e.g. 20): 
if "%COUNT%"=="" set COUNT=20
set /p IP=Server laptop IP (just press Enter if the servers are on THIS laptop): 
if "%IP%"=="" (
  start "Bots" cmd /k python bots.py %COUNT% --chat
) else (
  start "Bots" cmd /k python bots.py %COUNT% --chat --server %IP%
)
