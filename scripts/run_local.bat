@echo off

setlocal

set KAFKA_BOOTSTRAP_SERVERS=localhost:9092
set KAFKA_TOPIC=social_topic
set MONGO_URI=mongodb://localhost:27017

REM Export env vars so child processes inherit them
set MONGO_DB_NAME=socialpulse
set MONGO_COLLECTION=articles

echo KAFKA_BOOTSTRAP_SERVERS=%KAFKA_BOOTSTRAP_SERVERS%
echo KAFKA_TOPIC=%KAFKA_TOPIC%
echo MONGO_URI=%MONGO_URI%


REM Give Kafka/Mongo a moment to become reachable when starting via Docker
timeout /t 5 /nobreak >nul

REM RSS collector is ON-DEMAND now; it starts only after frontend calls /api/search.


echo Starting Stream Processor...
start cmd /k python -m socialpulse.processing.stream_processor --mode production --kafka-servers %KAFKA_BOOTSTRAP_SERVERS% --kafka-topic %KAFKA_TOPIC%

timeout /t 5 /nobreak >nul

echo Starting Dashboard...
start cmd /k python -m socialpulse.dashboard.app

endlocal





