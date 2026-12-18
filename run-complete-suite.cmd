@echo off
setlocal
cd /d "%~dp0"
chcp 65001 >nul
set "PYTHONUTF8=1"
set "PYTHONUNBUFFERED=1"
title Assignment 4 - LIVE VIDEO DEMO AND EVIDENCE CAPTURE

cls
echo.
echo ========================================================================================
echo  ASSIGNMENT 4 - LIVE VIDEO DEMO MODE
echo  Required Experiments 01-06 + BONUS Kafka Broker Failure and Replica Recovery
echo ========================================================================================
echo.
echo WHAT THIS RUN WILL SHOW:
echo  - Live producer ACK progress while events are being published.
echo  - Consumer Group assignments, offsets and LAG checks.
echo  - Kubernetes Pod deletion and automatic replacement.
echo  - Kafka DLQ, replay/deduplication and offset restart evidence.
echo  - Kafka Broker scale-down, ISR checks and automatic scale-up recovery.
echo.
echo WHAT WILL BE SAVED:
echo  - Full CMD transcript, command outputs and live producer logs.
echo  - Kubernetes snapshots, Kafka topics/groups, PostgreSQL verification and Pod logs.
echo  - Source-code snapshot with local Secret values redacted.
echo  - SUMMARY.txt, SUMMARY.md, RESULTS.csv and SHA-256 manifest.
echo  - A ZIP archive of the complete evidence folder.
echo.
echo SAFETY:
echo  - Namespace, PVCs and PostgreSQL rows are NOT deleted.
echo  - Test 02 deletes one Analytics Pod; Kubernetes replaces it.
echo  - Test 06 resets Analytics offsets only after you type YES.
echo  - Bonus temporarily scales Kafka 3 -^> 2 -^> 3 only after you type YES.
echo  - Keep this window open until EVIDENCE READY appears.
echo.

rem Select Python 3.11+ explicitly. Prefer Windows Python Launcher.
set "PYTHON_CMD="
py -3 -c "import sys; raise SystemExit(0 if sys.version_info >= (3,11) else 1)" >nul 2>&1
if not errorlevel 1 set "PYTHON_CMD=py -3"

if not defined PYTHON_CMD (
  python -c "import sys; raise SystemExit(0 if sys.version_info >= (3,11) else 1)" >nul 2>&1
  if not errorlevel 1 set "PYTHON_CMD=python"
)

if not defined PYTHON_CMD (
  echo [ERROR] Python 3.11 or newer was not found.
  echo Check installed versions using: py -0p
  pause
  exit /b 1
)

echo [PREFLIGHT] Selected Python:
%PYTHON_CMD% --version
%PYTHON_CMD% -c "import sys; print('[PREFLIGHT] Executable:', sys.executable)"

where minikube >nul 2>&1
if errorlevel 1 (
  echo [ERROR] Minikube was not found in PATH.
  pause
  exit /b 1
)

where docker >nul 2>&1
if errorlevel 1 (
  echo [WARNING] Docker CLI was not found in PATH. Tests require the existing Minikube cluster to be running.
)

echo.
echo [START] Launching verbose live test runner. All console output is also saved to evidence.
echo.
%PYTHON_CMD% -u scripts\automated_tests.py --suite all --video-mode
set "RESULT=%ERRORLEVEL%"

echo.
echo ========================================================================================
if "%RESULT%"=="0" (
  echo [SUCCESS] All executed experiments passed.
) else (
  echo [FAIL] One or more experiments failed. Open evidence\LATEST-RUN.txt and the latest video-demo folder.
)
echo ========================================================================================
echo.
echo Evidence root: %CD%\evidence
echo Open the latest folder and ZIP shown above for your video and submission evidence.
echo.
pause
exit /b %RESULT%
