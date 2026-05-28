@echo off

rem Run local services safely from repository root
setlocal

rem Resolve project root (scripts\run_local.bat is in scripts/)
set SCRIPT_DIR=%~dp0
pushd %SCRIPT_DIR%.. >nul 2>&1

rem Load .env values into current process environment (if present)
if exist "%CD%\.env" (
	for /f "usebackq tokens=1,* delims==" %%A in ("%CD%\.env") do (
		if not "%%A"=="" (
			if /i not "%%A:~0,1"=="#" (
				set "%%A=%%B"
			)
		)
	)
	echo Loaded environment from .env
)

rem Activate virtualenv if it exists
if exist "%CD%\venv\Scripts\activate.bat" (
	echo Activating virtualenv...
	call "%CD%\venv\Scripts\activate.bat"
) else (
	echo WARNING: virtualenv not found at %CD%\venv. Ensure you activated your venv manually.
)

rem Environment defaults (override before running if needed)
if not defined KAFKA_BOOTSTRAP_SERVERS set KAFKA_BOOTSTRAP_SERVERS=localhost:9092
if not defined KAFKA_TOPIC set KAFKA_TOPIC=social_topic
if not defined MONGO_URI set MONGO_URI=mongodb://localhost:27017
if not defined MONGO_DB_NAME set MONGO_DB_NAME=socialpulse
if not defined MONGO_COLLECTION set MONGO_COLLECTION=articles

echo KAFKA_BOOTSTRAP_SERVERS=%KAFKA_BOOTSTRAP_SERVERS%
echo KAFKA_TOPIC=%KAFKA_TOPIC%
echo MONGO_URI=%MONGO_URI%
if "%YOUTUBE_API_KEY%"=="" (
	echo YOUTUBE_COLLECTOR=disabled ^(YOUTUBE_API_KEY not set^)
) else (
	echo YOUTUBE_COLLECTOR=enabled
)

rem Give Kafka/Mongo a moment to become reachable when starting via Docker
timeout /t 5 /nobreak >nul

rem Verify minimal Python dependencies are available (pymongo used by processor)
python -c "import pymongo" 2>nul
if errorlevel 1 (
	echo.
	echo ERROR: Python dependency 'pymongo' not found in the active environment.
	echo Install with: python -m pip install -r requirements.txt
	echo Or: python -m pip install pymongo
	echo.
	pause
)

rem Verify YouTube dependency when API key is provided.
if not "%YOUTUBE_API_KEY%"=="" (
	python -c "import googleapiclient.discovery" 2>nul
	if errorlevel 1 (
		echo.
		echo ERROR: Python dependency 'google-api-python-client' not found.
		echo Install with: python -m pip install google-api-python-client
		echo YouTube collector will be skipped until installed.
		echo.
	)
)

rem RSS + YouTube collectors are started on-demand by the dashboard via /api/search.

echo Starting Stream Processor in a new window...
start "StreamProcessor" cmd /k "python -m socialpulse.processing.stream_processor --mode production --kafka-servers %KAFKA_BOOTSTRAP_SERVERS% --kafka-topic %KAFKA_TOPIC%"

timeout /t 2 /nobreak >nul

echo Starting Dashboard in a new window...
start "Dashboard" cmd /k "python -m socialpulse.dashboard.app"

echo Launched services. Use the dashboard to start collectors via /api/search.

popd >nul 2>&1
endlocal





