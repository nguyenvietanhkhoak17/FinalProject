# SocialPulse (MVP)

This repository contains an MVP for the SocialPulse keyword-driven social listening pipeline.

Quick start (development with sample data):

1. Create a virtualenv and install dependencies:

```bash
python -m venv .venv
.venv\Scripts\activate      # Windows
pip install -r requirements.txt
```

2. Start MongoDB and Kafka (Docker recommended):

```powershell
docker-compose up -d
```

3. Run the sample stream processor to load sample data into Mongo:

```bash
python -m socialpulse.processing.stream_processor
```

4. Start the dashboard:

```bash
set FLASK_APP=socialpulse.dashboard.app
python -m socialpulse.dashboard.app
```

Collectors support `--mode sample` to run without API keys.
