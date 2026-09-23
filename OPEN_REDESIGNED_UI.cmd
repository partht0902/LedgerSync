@echo off
cd /d "%~dp0"
where python >nul 2>&1
if not errorlevel 1 (
    python "%~dp0launch_ui.py"
    goto :done
)
where py >nul 2>&1
if not errorlevel 1 (
    py -3 "%~dp0launch_ui.py"
    goto :done
)
if exist "%LOCALAPPDATA%\Python\pythoncore-3.14-64\python.exe" (
    "%LOCALAPPDATA%\Python\pythoncore-3.14-64\python.exe" "%~dp0launch_ui.py"
) else (
    echo Python was not found. See INSTALL_UI.md for the explicit launch command.
)
:done
pause
