@echo off
rem Starts PayStream on real Kafka, crashes the fraud engine under load, then audits the money.
rem Double-click it. The outcome is also saved in results.txt.
cd /d "%~dp0"
rem One Kafka broker, for 8 GB computers. Delete the next line to use all three brokers.
set COMPOSE_FILE=docker-compose.yml;docker-compose.light.yml
echo PayStream test on real Kafka > results.txt
echo Started %date% %time% >> results.txt

rem Docker may be installed for this user only, without being on the PATH yet.
set "PATH=%PATH%;%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin;%ProgramFiles%\Docker\Docker\resources\bin"
where docker >nul 2>&1
if errorlevel 1 (
  echo.
  echo Docker Desktop is not installed.
  echo Get it from https://www.docker.com/products/docker-desktop/ and run this file again.
  echo RESULT: Docker is not installed >> results.txt
  goto end
)
docker info >nul 2>&1
if errorlevel 1 (
  echo.
  echo Docker Desktop is not running. Open it, wait until it is ready, and run this file again.
  echo RESULT: Docker is not running >> results.txt
  docker info >> results.txt 2>&1
  goto end
)

echo.
echo [1/4] Starting Kafka and all services. The first time takes several minutes...
docker compose up --build -d
if errorlevel 1 goto failed
start "" http://localhost:8000
timeout /t 10 /nobreak >nul

echo.
echo [2/4] Sending 1000 payments. The fraud engine will be killed after 15 seconds...
start "Fraud engine killer" /min cmd /c "timeout /t 15 /nobreak >nul & docker kill paystream-fraud-engine-1 & timeout /t 3 /nobreak >nul & docker start paystream-fraud-engine-1"
docker compose exec -T api python -m paystream.simulator --payments 1000 --rate 20 --wait 120 > simulator.tmp 2>&1
set SIM=%errorlevel%
type simulator.tmp
type simulator.tmp >> results.txt
del simulator.tmp
if not "%SIM%"=="0" goto failed

echo.
echo [3/4] Letting the last events finish...
timeout /t 10 /nobreak >nul

echo.
echo [4/4] Auditing the money and the Kafka topics...
docker compose exec -T api python -m paystream.verify > audit.tmp 2>&1
set AUDIT=%errorlevel%
type audit.tmp
type audit.tmp >> results.txt
del audit.tmp
if not "%AUDIT%"=="0" goto failed
docker inspect -f "Fraud engine last started {{.State.StartedAt}}" paystream-fraud-engine-1 >> results.txt
echo RESULT: everything passed on real Kafka >> results.txt
echo.
echo Everything passed on real Kafka.
goto end

:failed
echo RESULT: something failed, details below >> results.txt
docker compose ps -a >> results.txt 2>&1
docker compose logs --no-color --tail 60 >> results.txt 2>&1
echo.
echo Something failed. The details are in results.txt.

:end
echo.
pause
