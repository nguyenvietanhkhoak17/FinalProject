# SocialPulse (MVP)

SocialPulse is a keyword-driven social listening pipeline (collector → Kafka → stream processor → AI enrichment → MongoDB → dashboard).

This README explains how to **run the system step-by-step**.

---

## 1) Prerequisites

- **Python 3.x**
- **Docker** (recommended for Kafka + MongoDB)
- (Optional for “sample mode”, required for AI enrichment output quality)
  - **Ollama** running locally (the AI enrichment in `socialpulse/ai/enrichment.py` calls Ollama models)

---

## 2) Create a virtual environment & install dependencies

From the project root:

```bash
python -m venv .venv
.venv\Scripts\activate      # Windows
pip install -r requirements.txt
```

---

## 3) Start infrastructure (MongoDB + Kafka)

Docker compose starts:
- **Kafka** (port `9092`)
- **MongoDB** (port `27017`)
- **Zookeeper**

Run:

```powershell
docker-compose up -d
```

Check services are up (in Docker Desktop or by verifying ports are reachable).

---

## 4) Run Mode A — Sample pipeline (no Kafka / no API keys)

This mode runs the stream processor in `--mode sample`, which loads `data/sample_messages.json` into MongoDB.

### 4.1 Run the stream processor (sample)

```bash
python -m socialpulse.processing.stream_processor --mode sample
```

Notes:
- It writes enriched documents into MongoDB using collection name from `MONGO_COLLECTION` (default: `articles`).
- It also writes `debug_article.txt` during processing.

### 4.2 Start the dashboard

```bash
python -m socialpulse.dashboard.app
```

Then open:
- `http://localhost:5000/`

Dashboard API endpoints:
- `GET /api/stats`
- `GET /api/latest`

---

## 5) Run Mode B — Full production pipeline (Kafka + collectors + stream processor)

In production, the expected flow is:
1. **Collector(s)** publish messages to Kafka topic `KAFKA_TOPIC` (default `social_topic`)
2. **Stream processor** consumes from Kafka, scrapes/extracts articles, runs AI enrichment, and inserts into MongoDB
3. **Dashboard** reads from MongoDB

### 5.1 One-command start (Windows)

Run the provided batch script:

```bat
scripts\run_local.bat
```

What it starts:
- RSS collector: `python -m socialpulse.collectors.rss_collector --mode live --keyword %RSS_KEYWORD% --kafka-topic %KAFKA_TOPIC%`
- Stream processor (production): `python -m socialpulse.processing.stream_processor --mode production --kafka-servers ... --kafka-topic ...`
- Dashboard: `python -m socialpulse.dashboard.app`

The script uses these defaults:
- `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`
- `KAFKA_TOPIC=social_topic`
- `MONGO_URI=mongodb://localhost:27017`
- `RSS_KEYWORD=VinFast`

### 5.2 Manually running each component (if you prefer)

#### (a) Run a collector

Collectors support `--mode sample` to avoid API keys.

Example (RSS collector, production-style):

```bash
python -m socialpulse.collectors.rss_collector --mode live --keyword "VinFast" --kafka-topic social_topic
```

#### (b) Run the stream processor (Kafka consumer)

```bash
python -m socialpulse.processing.stream_processor --mode production --kafka-servers localhost:9092 --kafka-topic social_topic
```

Required for production mode:
- Kafka must be reachable
- Messages must exist on the configured Kafka topic

#### (c) Start the dashboard

```bash
python -m socialpulse.dashboard.app
```

---

## 6) Configuration knobs (environment variables)

### MongoDB
Used by `socialpulse/database/mongo.py` (via `get_db()`), and by the stream processor.

Common variables:
- `MONGO_URI` (default shown in `scripts/run_local.bat`): `mongodb://localhost:27017`
- `MONGO_DB_NAME` (default: `socialpulse`)
- `MONGO_COLLECTION` (default: `articles`)

### Kafka
- `--kafka-servers` / env: `KAFKA_BOOTSTRAP_SERVERS`
- `--kafka-topic` / env: `KAFKA_TOPIC` (default: `social_topic`)

### Dashboard
- `DASHBOARD_PORT` (default: `5000`)

### AI / Ollama timeouts
In `socialpulse/processing/stream_processor.py` and `socialpulse/ai/enrichment.py`:
- `AI_TIMEOUT_S` (default: `120`) affects the unified enrichment call.

---

## 7) What to expect / where to look

### MongoDB outputs
The stream processor inserts documents into:
- DB: `socialpulse` (default)
- Collection: `articles` (default)

Each document includes fields like:
- `title`, `url`, `source`, `timestamp`
- `full_text`, `summary`, `sentiment`, `topic`
- `entities`, `keywords`, `risk_level`

### Dashboard outputs
- `GET /api/stats` shows counts (total + sentiment buckets)
- `GET /api/latest` shows the latest inserted enriched articles

---

## Troubleshooting (quick)

- If dashboard shows empty data:
  - verify Mongo is running and that the stream processor inserted documents
- If production mode can’t start:
  - verify Kafka is up and the topic name matches what collectors publish
- If AI enrichment fails:
  - ensure Ollama is running and that the model names in `enrichment.py` are available

