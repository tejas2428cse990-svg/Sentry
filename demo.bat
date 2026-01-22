@echo off
REM Sentry Demo Script for Windows - Shows broker, producer, and consumer in action

setlocal enabledelayedexpansion

echo.
echo ================================
echo. Sentry Demo Script
echo ================================
echo.

REM Create bin directory
if not exist "bin" mkdir bin

REM Build binaries
echo [1/4] Building binaries...
go build -o ./bin/broker.exe ./cmd/broker/main.go
go build -o ./bin/producer.exe ./cmd/producer/main.go
go build -o ./bin/consumer.exe ./cmd/consumer/main.go
echo Done!
echo.

REM Start broker in background
echo [2/4] Starting broker (in separate window)...
start "Sentry Broker" cmd /k "cd /d %CD% && bin\broker.exe -addr :9092 -datadir ./data -id broker-1"
timeout /t 3 /nobreak
echo.

REM Run producer
echo [3/4] Running producer...
bin\producer.exe -broker localhost:9092 -topic orders -messages 5
timeout /t 2 /nobreak
echo.

REM Run consumer
echo [4/4] Running consumer...
bin\consumer.exe -broker localhost:9092 -topic orders -offset 10433 -messages 5
echo.

echo.
echo ================================
echo. Demo completed!
echo ================================
echo.

pause
