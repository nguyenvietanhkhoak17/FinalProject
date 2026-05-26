@echo off

setlocal

set KAFKA_BOOTSTRAP_SERVERS=localhost:9092
set KAFKA_TOPIC=socialpulse
set MONGO_URI=mongodb://localhost:27017
set RSS_KEYWORD=VinFast


echo KAFKA_BOOTSTRAP_SERVERS=%KAFKA_BOOTSTRAP_SERVERS%
echo KAFKA_TOPIC=%KAFKA_TOPIC%
echo MONGO_URI=%MONGO_URI%

REM Give Kafka/Mongo a moment to become reachable when starting via Docker
timeout /t 5 /nobreak >nul

echo Starting RSS Collector...
start cmd /k python -m socialpulse.collectors.rss_collector --mode live --keyword %RSS_KEYWORD% --kafka-topic %KAFKA_TOPIC%


timeout /t 5 /nobreak >nul

echo Starting Stream Processor...
start cmd /k python -m socialpulse.processing.stream_processor --mode production --kafka-servers %KAFKA_BOOTSTRAP_SERVERS% --kafka-topic %KAFKA_TOPIC%

timeout /t 5 /nobreak >nul

echo Starting Dashboard...
start cmd /k python -m socialpulse.dashboard.app

endlocal





