@echo off
setlocal
cd /d "%~dp0"

echo.
echo ============================================================
echo  Assignment 4 - Minikube deployment (Docker Desktop build)
echo ============================================================
echo.

where docker >nul 2>&1
if errorlevel 1 (
  echo [ERROR] Docker CLI was not found. Install Docker Desktop first.
  goto :failed
)
where minikube >nul 2>&1
if errorlevel 1 (
  echo [ERROR] Minikube was not found. Install Minikube first.
  goto :failed
)

docker info >nul 2>&1
if errorlevel 1 (
  echo [ERROR] Docker Desktop is not running. Start Docker Desktop and retry.
  goto :failed
)

echo [1/8] Checking Minikube...
minikube status >nul 2>&1
if errorlevel 1 (
  echo Starting Minikube. Existing profiles keep their original CPU/RAM/disk settings.
  minikube start --driver=docker --cpus=6 --memory=6144 --disk-size=30g
  if errorlevel 1 goto :failed
) else (
  echo Minikube is already running.
)

echo.
echo [2/8] Selecting context and checking a Kubernetes-matched kubectl...
minikube kubectl -- version --client
if errorlevel 1 goto :failed
minikube kubectl -- config use-context minikube
if errorlevel 1 goto :failed

echo.
echo [3/8] Pulling required base images through Docker Desktop...
echo If a pull returns 403, run "docker login" and retry.
docker pull python:3.12-slim
if errorlevel 1 goto :registry_failed

docker pull apache/kafka:3.9.1
if errorlevel 1 goto :registry_failed

docker pull postgres:16.6-alpine
if errorlevel 1 goto :registry_failed

echo.
echo [4/8] Building project images in the local Docker Desktop engine...
docker build -t bank-kafka:3.9.1 .\kafka
if errorlevel 1 goto :failed

docker build -t bank-event-app:1.0 .
if errorlevel 1 goto :failed

echo.
echo [5/8] Loading all images into Minikube's container runtime...
minikube image load bank-kafka:3.9.1
if errorlevel 1 goto :failed

minikube image load bank-event-app:1.0
if errorlevel 1 goto :failed

minikube image load postgres:16.6-alpine
if errorlevel 1 goto :failed

echo.
echo Verifying images in Minikube:
minikube image ls | findstr /I "bank-kafka bank-event-app postgres"
if errorlevel 1 goto :failed

echo.
echo [6/8] Applying Kubernetes manifests...
minikube kubectl -- apply -k k8s
if errorlevel 1 goto :failed

echo.
echo Recreating topic initialization Job...
minikube kubectl -- -n banking-a4 delete job kafka-topic-init --ignore-not-found
if errorlevel 1 goto :failed
minikube kubectl -- apply -f k8s\kafka-topics-job.yaml
if errorlevel 1 goto :failed

echo.
echo Restarting workloads so failed image pulls are retried immediately...
minikube kubectl -- -n banking-a4 rollout restart statefulset/postgres
if errorlevel 1 goto :failed
minikube kubectl -- -n banking-a4 rollout restart statefulset/kafka
if errorlevel 1 goto :failed
minikube kubectl -- -n banking-a4 rollout restart deployment/producer
if errorlevel 1 goto :failed
minikube kubectl -- -n banking-a4 rollout restart deployment/analytics-consumer
if errorlevel 1 goto :failed
minikube kubectl -- -n banking-a4 rollout restart deployment/fraud-consumer
if errorlevel 1 goto :failed

echo.
echo [7/8] Waiting for PostgreSQL, Kafka, Topics and applications...
minikube kubectl -- -n banking-a4 rollout status statefulset/postgres --timeout=300s
if errorlevel 1 goto :failed

minikube kubectl -- -n banking-a4 rollout status statefulset/kafka --timeout=600s
if errorlevel 1 goto :failed

minikube kubectl -- -n banking-a4 wait --for=condition=complete job/kafka-topic-init --timeout=600s
if errorlevel 1 goto :failed

minikube kubectl -- -n banking-a4 rollout status deployment/producer --timeout=300s
if errorlevel 1 goto :failed

minikube kubectl -- -n banking-a4 rollout status deployment/analytics-consumer --timeout=300s
if errorlevel 1 goto :failed

minikube kubectl -- -n banking-a4 rollout status deployment/fraud-consumer --timeout=300s
if errorlevel 1 goto :failed

echo.
echo [8/8] Final Kubernetes status:
minikube kubectl -- -n banking-a4 get pods -o wide
minikube kubectl -- -n banking-a4 get pvc
minikube kubectl -- -n banking-a4 get services

echo.
echo ============================================================
echo  DEPLOYMENT COMPLETED
echo ============================================================
echo Open a SECOND CMD window and run:
echo minikube kubectl -- -n banking-a4 port-forward svc/producer 8000:8000
echo Then run:
echo python scripts\demo.py --base-url http://127.0.0.1:8000
echo.
exit /b 0

:registry_failed
echo.
echo [ERROR] Docker Hub image download failed.
echo Run: docker login
echo Then test: docker pull python:3.12-slim
echo Do not continue until all three base-image pulls succeed.
goto :failed

:failed
echo.
echo [ERROR] Deployment did not complete.
echo Useful diagnostics:
echo minikube kubectl -- -n banking-a4 get pods -o wide
echo minikube kubectl -- -n banking-a4 get events --sort-by=.lastTimestamp
exit /b 1
