@echo off
echo ========================================================
echo  Launching AirScope Mumbai Real-Time BDA Platform
echo ========================================================
cd /d %~dp0

start "AirScope Backend API" cmd /k "set HOST=127.0.0.1 && python wsgi.py"
start "AirScope React Frontend" cmd /k "cd frontend && npm run dev"

echo.
echo [1] Backend running on:  http://127.0.0.1:5000
echo [2] Frontend running on: http://127.0.0.1:5173
echo.
echo Press any key to close this launcher window (services stay running).
pause > nul
