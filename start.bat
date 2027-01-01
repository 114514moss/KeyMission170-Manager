@echo off
rem KeyMission 170 Manager launcher.
rem Double-click: reuse/build a virtual environment, install requirements and start the server.
rem Optional overrides: KM170_VENV, KM170_PYTHON, KM170_TOOLS, KM170_PORT, KM170_NO_BROWSER.
setlocal EnableExtensions DisableDelayedExpansion
cd /d "%~dp0"
title KeyMission 170 Manager

set "VENV_DIR=%~dp0.venv"
if defined KM170_VENV set "VENV_DIR=%KM170_VENV:"=%"
if "%VENV_DIR:~-1%"=="\" set "VENV_DIR=%VENV_DIR:~0,-1%"
set "VENV_PY=%VENV_DIR%\Scripts\python.exe"
set "PY_CMD="
set "UV_EXE="

if not exist "requirements.txt" goto :err_no_requirements

rem ---------- 1. Fast path: existing environment with all required imports ----------
if not exist "%VENV_PY%" goto :find_python
"%VENV_PY%" -c "import fastapi, uvicorn, PIL, websockets" >nul 2>nul
if not errorlevel 1 goto :ready
"%VENV_PY%" -c "import sys" >nul 2>nul
if errorlevel 1 goto :err_broken_venv
rem Existing environment but dependencies are missing/incomplete: install into it.
goto :install_deps

rem ---------- 2. Locate a real Python 3.11+ interpreter ----------
:find_python
call :try_km170_python
if defined PY_CMD goto :create_venv_py
call :try_py_launcher
if defined PY_CMD goto :create_venv_py
call :try_python_cmd
if defined PY_CMD goto :create_venv_py
call :scan_common_python
if defined PY_CMD goto :create_venv_py

rem ---------- 3a. No Python found: bootstrap portable uv (which provides Python 3.12) ----------
echo [Setup] Python 3.11+ was not found. Bootstrapping portable uv...
call :ensure_uv
if not defined UV_EXE goto :err_no_python_uv
goto :create_venv_uv

:create_venv_py
echo [Setup] Creating virtual environment: "%VENV_DIR%"
%PY_CMD% -m venv "%VENV_DIR%"
if errorlevel 1 goto :err_venv_py
goto :install_deps

:create_venv_uv
echo [Setup] Creating virtual environment with uv: "%VENV_DIR%"
"%UV_EXE%" venv --python 3.12 "%VENV_DIR%"
if errorlevel 1 goto :err_uv_venv
goto :install_deps

rem ---------- 4. Install dependencies (default index, then Tsinghua mirror) ----------
:install_deps
if not exist "%VENV_PY%" goto :err_venv_missing
echo [Setup] Installing dependencies from requirements.txt ...
"%VENV_PY%" -m pip --version >nul 2>nul
if errorlevel 1 goto :install_deps_uv
"%VENV_PY%" -m pip install --disable-pip-version-check --timeout 20 --retries 2 -r requirements.txt
if not errorlevel 1 goto :verify_imports
echo [Setup] Default package index failed, retrying with Tsinghua mirror...
"%VENV_PY%" -m pip install --disable-pip-version-check --timeout 20 --retries 2 -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple
if not errorlevel 1 goto :verify_imports
goto :err_pip

:install_deps_uv
call :ensure_uv
if not defined UV_EXE goto :err_no_uv_pip
echo [Setup] Installing dependencies with uv ...
"%UV_EXE%" pip install --python "%VENV_PY%" -r requirements.txt
if not errorlevel 1 goto :verify_imports
echo [Setup] Default package index failed, retrying with Tsinghua mirror...
"%UV_EXE%" pip install --python "%VENV_PY%" -r requirements.txt --default-index https://pypi.tuna.tsinghua.edu.cn/simple
if not errorlevel 1 goto :verify_imports
goto :err_pip

:verify_imports
"%VENV_PY%" -c "import fastapi, uvicorn, PIL, websockets" >nul 2>nul
if errorlevel 1 goto :err_import

rem ---------- 5. Launch ----------
:ready
if defined KM170_NO_BROWSER goto :no_browser
set "KM170_OPEN_BROWSER=1"
goto :port_check
:no_browser
set "KM170_OPEN_BROWSER="

:port_check
if not defined KM170_PORT set "KM170_PORT=8000"
call :validate_port

echo.
echo  KeyMission 170 Manager
echo  URL: http://localhost:%KM170_PORT%
echo  Press Ctrl+C to stop the server.
echo.
"%VENV_PY%" main.py
if errorlevel 1 goto :err_server
endlocal
exit /b 0

rem ---------- Error handlers ----------
:err_no_requirements
echo [ERROR] requirements.txt not found next to start.bat.
goto :fail

:err_broken_venv
echo [ERROR] The virtual environment at "%VENV_DIR%" is broken and cannot start.
echo         Delete that folder and run start.bat again.
goto :fail

:err_venv_missing
echo [ERROR] Virtual environment creation did not produce "%VENV_PY%".
goto :fail

:err_venv_py
echo [ERROR] Failed to create the virtual environment with: %PY_CMD%
goto :fail

:err_no_python_uv
echo [ERROR] Could not find Python or download uv. Install Python 3.11+ from https://www.python.org/downloads/ and run start.bat again.
goto :fail

:err_uv_venv
echo [ERROR] uv could not create the virtual environment. Check your network connection.
goto :fail

:err_no_uv_pip
echo [ERROR] No pip or uv available to install dependencies.
goto :fail

:err_pip
echo [ERROR] Failed to install Python dependencies. Check your network connection.
goto :fail

:err_import
echo [ERROR] Dependencies were installed but cannot be imported.
goto :fail

:err_server
echo.
echo [ERROR] The server exited unexpectedly. See the messages above.
goto :fail

:fail
pause
endlocal
exit /b 1

rem ---------- Subroutine: Python discovery ----------
:try_km170_python
if not defined KM170_PYTHON exit /b 0
set "CAND=%KM170_PYTHON:"=%"
if not defined CAND exit /b 0
if exist "%CAND%" goto :try_km170_python_path
call :probe_python_cmd "%CAND%"
if defined PY_CMD exit /b 0
goto :try_km170_python_warn
:try_km170_python_path
call :probe_python_path "%CAND%"
if defined PY_CMD exit /b 0
:try_km170_python_warn
echo [Setup] Warning: KM170_PYTHON="%KM170_PYTHON%" is not a usable Python 3.11+ interpreter; continuing auto-detection.
exit /b 0

:try_py_launcher
if defined PY_CMD exit /b 0
where py >nul 2>nul
if errorlevel 1 exit /b 0
call :probe_python_cmd "py -3"
exit /b 0

:try_python_cmd
if defined PY_CMD exit /b 0
for /f "delims=" %%P in ('where python 2^>nul') do call :probe_python_path "%%~P"
exit /b 0

:scan_common_python
if defined PY_CMD exit /b 0
if not defined LOCALAPPDATA set "LOCALAPPDATA=%USERPROFILE%\AppData\Local"
if not defined ProgramFiles set "ProgramFiles=C:\Program Files"
set "PF86=%ProgramFiles(x86)%"
if not defined PF86 set "PF86=C:\Program Files (x86)"
for /d %%D in ("%LOCALAPPDATA%\Programs\Python\Python3*") do call :probe_python_path "%%~fD\python.exe"
if defined PY_CMD exit /b 0
for /d %%D in ("%ProgramFiles%\Python3*") do call :probe_python_path "%%~fD\python.exe"
if defined PY_CMD exit /b 0
for /d %%D in ("%PF86%\Python3*") do call :probe_python_path "%%~fD\python.exe"
if defined PY_CMD exit /b 0
for /d %%D in ("C:\Python3*") do call :probe_python_path "%%~fD\python.exe"
if defined PY_CMD exit /b 0
call :probe_python_path "%USERPROFILE%\miniconda3\python.exe"
if defined PY_CMD exit /b 0
call :probe_python_path "%USERPROFILE%\anaconda3\python.exe"
if defined PY_CMD exit /b 0
call :probe_python_path "%LOCALAPPDATA%\miniconda3\python.exe"
if defined PY_CMD exit /b 0
call :probe_python_path "%LOCALAPPDATA%\anaconda3\python.exe"
if defined PY_CMD exit /b 0
call :probe_python_path "%ProgramData%\miniconda3\python.exe"
if defined PY_CMD exit /b 0
call :probe_python_path "%ProgramData%\anaconda3\python.exe"
exit /b 0

:probe_python_path
if defined PY_CMD exit /b 0
if not exist "%~1" exit /b 0
"%~1" -c "import sys; sys.exit(0 if sys.version_info >= (3, 11) else 1)" >nul 2>nul
if errorlevel 1 exit /b 0
set "PY_CMD="%~1""
exit /b 0

:probe_python_cmd
if defined PY_CMD exit /b 0
%~1 -c "import sys; sys.exit(0 if sys.version_info >= (3, 11) else 1)" >nul 2>nul
if errorlevel 1 exit /b 0
set "PY_CMD=%~1"
exit /b 0

rem ---------- Subroutine: validate KM170_PORT ----------
:validate_port
set "PORT_RAW=%KM170_PORT:"=%"
if not "%KM170_PORT%"=="%PORT_RAW%" goto :port_invalid
set "PORT_BAD="
for /f "delims=0123456789" %%A in ("%PORT_RAW%") do set "PORT_BAD=1"
if defined PORT_BAD goto :port_invalid
if "%PORT_RAW%"=="" goto :port_invalid
if "%PORT_RAW:~0,1%"=="0" goto :port_invalid
if not "%PORT_RAW:~5%"=="" goto :port_invalid
if %PORT_RAW% GTR 65535 goto :port_invalid
exit /b 0
:port_invalid
echo [Setup] Warning: KM170_PORT="%KM170_PORT%" is not a valid port (1-65535); using 8000.
set "KM170_PORT=8000"
exit /b 0

rem ---------- Subroutine: obtain portable uv (used when Python is missing or pip is absent) ----------
:ensure_uv
if defined UV_EXE if exist "%UV_EXE%" exit /b 0
set "UV_EXE="
for /f "delims=" %%U in ('where uv.exe 2^>nul') do if not defined UV_EXE set "UV_EXE=%%~U"
if defined UV_EXE if exist "%UV_EXE%" goto :ensure_uv_use
set "UV_EXE="
if not defined KM170_TOOLS if not defined LOCALAPPDATA set "LOCALAPPDATA=%USERPROFILE%\AppData\Local"
if not defined KM170_TOOLS set "KM170_TOOLS=%LOCALAPPDATA%\KeyMission170\tools"
set "KM170_TOOLS=%KM170_TOOLS:"=%"
if not defined KM170_TOOLS set "KM170_TOOLS=%LOCALAPPDATA%\KeyMission170\tools"
set "UV_LOCAL=%KM170_TOOLS%\uv\uv.exe"
if exist "%UV_LOCAL%" set "UV_EXE=%UV_LOCAL%"
if defined UV_EXE goto :ensure_uv_use
if not exist "%KM170_TOOLS%" mkdir "%KM170_TOOLS%" >nul 2>nul
if not exist "%KM170_TOOLS%" goto :ensure_uv_nodir
echo [Setup] Downloading uv from GitHub to "%KM170_TOOLS%\uv" ...
powershell -NoProfile -ExecutionPolicy Bypass -Command "try { [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12 } catch {}; $ErrorActionPreference = 'Stop'; $ProgressPreference = 'SilentlyContinue'; try { $d = $env:KM170_TOOLS; $zip = Join-Path $d 'uv.zip'; $dst = Join-Path $d 'uv'; Invoke-WebRequest -UseBasicParsing -Uri 'https://github.com/astral-sh/uv/releases/latest/download/uv-x86_64-pc-windows-msvc.zip' -OutFile $zip -TimeoutSec 120; Expand-Archive -Force -Path $zip -DestinationPath $dst } catch { Write-Host ('uv download failed: ' + $_.Exception.Message); exit 1 }"
if not exist "%UV_LOCAL%" goto :ensure_uv_failed
set "UV_EXE=%UV_LOCAL%"
if exist "%KM170_TOOLS%\uv.zip" del /f /q "%KM170_TOOLS%\uv.zip" >nul 2>nul
goto :ensure_uv_use

:ensure_uv_use
echo [Setup] Using uv: "%UV_EXE%"
exit /b 0

:ensure_uv_failed
echo [Setup] Warning: uv download or extraction failed.
exit /b 0

:ensure_uv_nodir
echo [Setup] Warning: cannot create tools directory "%KM170_TOOLS%".
exit /b 0
