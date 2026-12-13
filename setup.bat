@echo off
echo ========================================================
echo   AirScope Mumbai - Initial Setup for New Machines
echo ========================================================
echo.
echo [1/2] Installing Python backend packages from requirements.txt...
pip install -r requirements.txt
if %errorlevel% neq 0 (
    echo [ERROR] Failed to install Python dependencies. Ensure Python is in your PATH.
    pause
    exit /b %errorlevel%
)

echo.
echo [2/2] Installing React frontend dependencies...
cd frontend
call npm install
cd ..
if %errorlevel% neq 0 (
    echo [ERROR] Failed to install Node.js dependencies. Ensure Node.js and npm are installed.
    pause
    exit /b %errorlevel%
)

echo.
echo ========================================================
echo   Setup Complete!
echo   You can now double-click 'start_all.bat' to run the app.
echo ========================================================
pause
