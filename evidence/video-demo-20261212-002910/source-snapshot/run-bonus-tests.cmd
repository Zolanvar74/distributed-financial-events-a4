@echo off
setlocal
cd /d "%~dp0"
chcp 65001 >nul
set "PYTHONUTF8=1"
set "PYTHONUNBUFFERED=1"

echo.
echo ============================================================
echo  Assignment 4 - Bonus Kafka Broker Failure Test
echo ============================================================
echo.

rem Select Python 3.11+ explicitly. Prefer the Windows Python Launcher so
rem this works even when `python` on PATH points to an older Python (e.g. 3.7).
set "PYTHON_CMD="
py -3 -c "import sys; raise SystemExit(0 if sys.version_info >= (3,11) else 1)" >nul 2>&1
if not errorlevel 1 set "PYTHON_CMD=py -3"

if not defined PYTHON_CMD (
  python -c "import sys; raise SystemExit(0 if sys.version_info >= (3,11) else 1)" >nul 2>&1
  if not errorlevel 1 set "PYTHON_CMD=python"
)

if not defined PYTHON_CMD (
  echo [ERROR] Python 3.11 or newer was not found.
  echo The `python` command may point to an older installation such as Python 3.7.
  echo Check installed versions with: py -0p
  echo Check the launcher-selected version with: py -3 --version
  echo Install Python 3.11+ and enable the Windows Python Launcher if needed.
  pause
  exit /b 1
)

echo [OK] Selected host Python:
%PYTHON_CMD% --version
%PYTHON_CMD% -c "import sys; print('[OK] Executable:', sys.executable)"

where minikube >nul 2>&1
if errorlevel 1 (
  echo [ERROR] Minikube was not found. Start/install Minikube first.
  pause
  exit /b 1
)

%PYTHON_CMD% scripts\automated_tests.py --suite bonus --video-mode
set "RESULT=%ERRORLEVEL%"
if not "%RESULT%"=="0" (
  echo.
  echo [FAIL] Bonus experiment failed. See the latest evidence\video-demo-* folder.
) else (
  echo.
  echo [SUCCESS] Bonus experiment passed or was explicitly skipped.
)
echo.
pause
exit /b %RESULT%
