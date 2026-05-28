# BÁO CÁO ĐỒ ÁN CUỐI KỲ
## Môn: Big Data
## Đề tài: SocialPulse — Hệ thống Social Listening theo thời gian thực

---

| Thông tin | Chi tiết |
|---|---|
| Môn học | Big Data |
| Học kỳ | HK2 – 2025/2026 |
| Tên đề tài | SocialPulse – Real-time Social Listening Pipeline |
| Công nghệ chính | Apache Kafka · MongoDB · Python · Ollama (LLM) · Flask |

---

## MỤC LỤC

1. [Giới thiệu đề tài](#1-giới-thiệu-đề-tài)
2. [Kiến trúc hệ thống](#2-kiến-trúc-hệ-thống)
3. [Các thành phần kỹ thuật](#3-các-thành-phần-kỹ-thuật)
4. [Tính Big Data của dự án](#4-tính-big-data-của-dự-án)
5. [Chi tiết triển khai](#5-chi-tiết-triển-khai)
6. [Kết quả đạt được](#6-kết-quả-đạt-được)
7. [Hạn chế và hướng phát triển](#7-hạn-chế-và-hướng-phát-triển)
8. [Hướng dẫn cài đặt và chạy](#8-hướng-dẫn-cài-đặt-và-chạy)
9. [Kết luận](#9-kết-luận)

---

## 1. Giới thiệu đề tài

### 1.1 Bối cảnh

Trong thời đại thông tin bùng nổ, lượng nội dung được tạo ra mỗi ngày trên các nền tảng số (báo điện tử, YouTube, mạng xã hội) là khổng lồ và liên tục tăng trưởng. Các doanh nghiệp, tổ chức và cá nhân có nhu cầu theo dõi dư luận xã hội xung quanh một chủ đề cụ thể — còn gọi là **Social Listening** — để đưa ra quyết định kịp thời.

Bài toán Social Listening đặt ra các thách thức điển hình của Big Data:
- **Volume**: Hàng nghìn bài báo, video, bình luận được xuất bản mỗi giờ.
- **Velocity**: Thông tin cần được thu thập, xử lý và hiển thị trong thời gian thực (near real-time).
- **Variety**: Dữ liệu đến từ nhiều nguồn khác nhau (RSS feeds, YouTube API), nhiều ngôn ngữ (Tiếng Việt, Tiếng Anh).
- **Veracity**: Cần lọc, làm sạch và đánh giá độ tin cậy của nội dung.

### 1.2 Mục tiêu

Xây dựng hệ thống **SocialPulse** — một pipeline Big Data hoàn chỉnh có khả năng:

1. Thu thập dữ liệu từ nhiều nguồn (RSS feeds báo Việt Nam + quốc tế, YouTube) theo keyword do người dùng nhập.
2. Truyền dữ liệu qua message broker (Apache Kafka) để đảm bảo tính scalable và fault-tolerant.
3. Xử lý stream: scrape nội dung bài viết, phát hiện ngôn ngữ, dịch sang tiếng Việt, phân tích AI (tóm tắt, sentiment, entities, keywords, risk level).
4. Lưu trữ kết quả vào MongoDB.
5. Hiển thị kết quả real-time trên dashboard web với cập nhật tự động.

### 1.3 Phạm vi

- Nguồn dữ liệu: 7 báo điện tử Việt Nam + 8 nguồn tin quốc tế (Google News, Bing News, Yahoo News) + YouTube.
- Ngôn ngữ xử lý: Tiếng Việt (chính), Tiếng Anh (có dịch tự động).
- Mô hình AI: Ollama local (qwen3:1.7b cho enrichment, llama3.2:3b cho dịch thuật).

---

## 2. Kiến trúc hệ thống

### 2.1 Sơ đồ tổng thể

```
┌─────────────────────────────────────────────────────────────────────┐
│                        NGƯỜI DÙNG (Browser)                         │
│                    Nhập keyword → Start Tracking                     │
└──────────────────────────────┬──────────────────────────────────────┘
                               │ POST /api/search
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     FLASK DASHBOARD (app.py)                        │
│  - Quản lý session lifecycle (SEARCHING → PROCESSING → COMPLETED)   │
│  - Spawn collector subprocesses                                      │
│  - API: /api/search_status, /api/latest, /api/stats                 │
└──────────┬──────────────────────────────────────┬───────────────────┘
           │ subprocess                            │ subprocess
           ▼                                       ▼
┌──────────────────────┐              ┌────────────────────────┐
│   RSS COLLECTOR      │              │  YOUTUBE COLLECTOR     │
│  rss_collector.py    │              │  youtube_collector.py  │
│                      │              │                        │
│ - 7 báo VN           │              │ - YouTube Data API v3  │
│ - 8 nguồn quốc tế    │              │ - Videos + Comments    │
│ - Token-overlap       │              │ - Relevance filter     │
│   keyword matching   │              │                        │
└──────────┬───────────┘              └────────────┬───────────┘
           │                                        │
           └──────────────┬─────────────────────────┘
                          │ Kafka Producer (kafka-python)
                          ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    APACHE KAFKA (Docker)                             │
│                   Topic: social_topic                                │
│  - Message broker đảm bảo durability và decoupling                  │
│  - Dual listener: localhost:9092 (host) + kafka:29092 (container)   │
└──────────────────────────────┬──────────────────────────────────────┘
                               │ KafkaConsumer (group: socialpulse_processor)
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                  STREAM PROCESSOR (stream_processor.py)             │
│                                                                      │
│  1. URL Resolution (url → origin_link → link → guid → synthetic)    │
│  2. Article Scraping (trafilatura)                                   │
│  3. Language Detection (langdetect + Vietnamese heuristic)          │
│  4. Translation to Vietnamese (Ollama llama3.2:3b)                  │
│  5. AI Enrichment (Ollama qwen3:1.7b):                              │
│     - Summary (tóm tắt tiếng Việt)                                  │
│     - Sentiment (positive / neutral / negative)                     │
│     - Topic (chủ đề)                                                │
│     - Entities (thực thể: người, tổ chức, địa điểm)                │
│     - Keywords (từ khóa quan trọng)                                 │
│     - Risk Level (low / medium / high)                              │
│  6. Session lifecycle management + cooperative cancellation         │
└──────────────────────────────┬──────────────────────────────────────┘
                               │ insert_one()
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    MONGODB (Docker)                                  │
│  DB: socialpulse                                                     │
│  Collections:                                                        │
│    - articles: enriched article documents                           │
│    - sessions: session lifecycle state                              │
└──────────────────────────────┬──────────────────────────────────────┘
                               │ find() polling
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                  FLASK DASHBOARD (Real-time UI)                     │
│  - Polling /api/search_status mỗi 1.5s                              │
│  - Polling /api/latest mỗi 2s                                       │
│  - Trigger reload ngay khi mongo_count tăng                         │
│  - Hiển thị: title, summary (VI), sentiment, entities, keywords,    │
│    risk level, source, timestamp                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### 2.2 Luồng dữ liệu chi tiết

```
Keyword Input
    │
    ├─► RSS Collector ──► feedparser ──► keyword matching ──► Kafka message
    │                                    (token-overlap scoring)
    │
    └─► YouTube Collector ──► YouTube API v3 ──► videos + comments ──► Kafka message
                                                                              │
                                                                              ▼
                                                                    Kafka Topic: social_topic
                                                                              │
                                                                              ▼
                                                                    Stream Processor
                                                                              │
                                                              ┌───────────────┼───────────────┐
                                                              ▼               ▼               ▼
                                                         trafilatura    langdetect       Ollama AI
                                                         (scrape)      (detect lang)   (enrich)
                                                              │               │               │
                                                              └───────────────┴───────────────┘
                                                                              │
                                                                              ▼
                                                                         MongoDB
                                                                              │
                                                                              ▼
                                                                    Dashboard (real-time)
```

---

## 3. Các thành phần kỹ thuật

### 3.1 Thu thập dữ liệu (Data Ingestion Layer)

#### RSS Collector (`socialpulse/collectors/rss_collector.py`)

Collector RSS là thành phần thu thập dữ liệu chính, hoạt động theo cơ chế on-demand (chạy một lần theo keyword rồi thoát).

**Nguồn dữ liệu:**
- **Báo Việt Nam (local feeds):** VnExpress (tin mới + kinh doanh), Tuổi Trẻ, Dân Trí, Thanh Niên, CafeF, VietnamNet — tổng cộng 7 feeds.
- **Nguồn quốc tế (global fallback):** Google News (US/VN/GB/AU/CA), Bing News, Yahoo News — 8 templates, được kích hoạt khi local feeds trả về ít hơn 12 kết quả.

**Thuật toán lọc keyword:**
Thay vì substring matching đơn giản (dễ gây false positive), hệ thống dùng **token-overlap scoring**:

```
score = token_set_ratio × repetition_factor

token_set_ratio = |matched_tokens| / |keyword_tokens|
repetition_factor = 1.0 + min(1.5, occurrences / (|matched| × 3.0))

Ngưỡng chấp nhận:
  - keyword 1 token: score ≥ 0.65
  - keyword ≥ 2 tokens: score ≥ 0.50
```

**Session lifecycle integration:** Mỗi feed được scan đều cập nhật trạng thái session trong MongoDB (`feeds_scanned`, `kafka_messages_produced`). Khi hoàn thành, gửi control message `SESSION_COMPLETE` để stream processor biết tổng số messages đã produce.

#### YouTube Collector (`socialpulse/collectors/youtube_collector.py`)

Thu thập video và comment từ YouTube Data API v3:
- Tìm kiếm tối đa 15 video theo keyword, ưu tiên ngôn ngữ Việt (`relevanceLanguage=vi`).
- Với mỗi video: emit 1 message chứa title + description, sau đó emit tối đa 50 top-level comments.
- Mỗi comment có URL duy nhất (`video_url#comment-{id}`) để tránh duplicate trong MongoDB.

### 3.2 Message Broker (Apache Kafka)

**Cấu hình Docker:**
```yaml
KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
```

Dual-listener cho phép:
- `localhost:9092`: collector và stream processor chạy trên host machine kết nối được.
- `kafka:29092`: các container trong Docker network kết nối được.

**Producer (`socialpulse/kafka/producer.py`):**
- `RealProducer`: wrap `kafka-python` với `send()` và `flush()`.
- `DummyProducer`: fallback khi Kafka không khả dụng, in ra stdout (dry-run mode).

**Consumer (trong `stream_processor.py`):**
- `group_id = "socialpulse_processor"` — đảm bảo mỗi message chỉ được xử lý một lần.
- `auto_offset_reset = "latest"` — chỉ xử lý messages mới từ thời điểm consumer khởi động.
- Retry logic: 10 lần thử kết nối, backoff 2 giây mỗi lần.

### 3.3 Stream Processing (`socialpulse/processing/stream_processor.py`)

Đây là thành phần trung tâm của pipeline, xử lý từng Kafka message theo các bước tuần tự:

**Bước 1 — URL Resolution:**
Fallback chain: `url` → `origin_link` → `link` → `guid` → `synthetic://topic/hash`

**Bước 2 — Article Scraping:**
Dùng `trafilatura` để fetch và extract nội dung chính của bài viết, loại bỏ navigation, quảng cáo, footer. Với YouTube: dùng `content` + `description` trực tiếp.

**Bước 3 — Language Detection:**
`langdetect` library + heuristic fallback dựa trên ký tự đặc trưng tiếng Việt (ă, â, đ, ê, ô, ơ, ư...).

**Bước 4 — Translation:**
Nếu ngôn ngữ phát hiện không phải `vi`, dịch title và summary sang tiếng Việt qua Ollama (`llama3.2:3b`). Lưu cả bản gốc (`title_original`, `summary_original`) và bản dịch.

**Bước 5 — AI Enrichment:**
Gọi Ollama (`qwen3:1.7b`) với unified prompt, trả về JSON:
```json
{
  "summary": "Tóm tắt bài viết...",
  "sentiment": "positive|neutral|negative",
  "topic": "Chủ đề chính...",
  "entities": ["VinFast", "Hà Nội", ...],
  "keywords": ["xe điện", "thị trường", ...],
  "risk_level": "low|medium|high"
}
```

**Bước 6 — MongoDB Insert:**
Document đầy đủ được insert vào collection `articles`. Unique index trên `url` ngăn duplicate.

**Cooperative Cancellation:**
Mỗi bước kiểm tra `session_status == CANCELLED` trước khi tiếp tục. Khi người dùng search keyword mới, session cũ bị cancel và stream processor bỏ qua các messages thuộc session cũ.

### 3.4 Lưu trữ (MongoDB)

**Collection `articles`** — Schema của mỗi document:

| Field | Kiểu | Mô tả |
|---|---|---|
| `url` | String (unique) | URL bài viết |
| `title` | String | Tiêu đề (tiếng Việt) |
| `title_original` | String | Tiêu đề gốc |
| `source` | String | Nguồn (vnexpress, youtube...) |
| `timestamp` | String | Thời gian xuất bản |
| `full_text` | String | Nội dung đầy đủ |
| `summary` | String | Tóm tắt tiếng Việt |
| `summary_original` | String | Tóm tắt ngôn ngữ gốc |
| `sentiment` | String | positive/neutral/negative |
| `topic` | String | Chủ đề AI phân loại |
| `entities` | Array | Thực thể được nhắc đến |
| `keywords` | Array | Từ khóa quan trọng |
| `risk_level` | String | low/medium/high |
| `language` | String | Ngôn ngữ phát hiện |
| `translated` | Boolean | Có dịch hay không |
| `search_keyword` | String | Keyword người dùng nhập |
| `search_keyword_normalized` | String | Keyword đã normalize |
| `session_id` | String | ID phiên tìm kiếm |
| `created_at` | DateTime | Thời gian insert |

**Collection `sessions`** — Theo dõi lifecycle của mỗi phiên tìm kiếm:
- Trạng thái: `SEARCHING → FETCHING → PROCESSING → AI_PROCESSING → COMPLETED / NO_RESULTS / CANCELLED / ERROR`
- Counters: `messages_produced`, `messages_consumed`, `messages_processed`, `mongo_inserted`, `mongo_duplicates`

### 3.5 Dashboard (`socialpulse/dashboard/`)

**Backend (Flask):**
- `POST /api/search`: Khởi tạo session, spawn collector subprocesses.
- `GET /api/search_status`: Trả về trạng thái session + `mongo_count` real-time.
- `GET /api/latest`: Trả về articles theo keyword với 3-tier query (exact → expansion → regex fallback).
- `GET /api/stats`: Thống kê sentiment (total, positive, negative, neutral).

**Frontend (Vanilla JS + Bootstrap 5):**
- Polling `/api/search_status` mỗi 1.5 giây.
- Polling `/api/latest` mỗi 2 giây.
- Trigger reload ngay lập tức khi `mongo_count` tăng (không chờ `SESSION_COMPLETE`).
- Signature-based diff: chỉ re-render DOM khi danh sách articles thực sự thay đổi.
- Toggle "Show original" để xem nội dung ngôn ngữ gốc.

---

## 4. Tính Big Data của dự án

### 4.1 Đáp ứng mô hình 5V của Big Data

| Đặc tính | Biểu hiện trong SocialPulse |
|---|---|
| **Volume** | Thu thập từ 15+ nguồn RSS + YouTube API. Mỗi lần search có thể produce hàng trăm messages. MongoDB lưu trữ không giới hạn với persistent volume. |
| **Velocity** | Pipeline streaming: Kafka nhận message → stream processor xử lý ngay lập tức → dashboard cập nhật trong vòng 2-5 giây sau khi article được insert. |
| **Variety** | Dữ liệu đa dạng: bài báo (text), video description, YouTube comments. Đa ngôn ngữ: Tiếng Việt + Tiếng Anh (+ các ngôn ngữ khác qua dịch tự động). Đa nguồn: RSS XML, YouTube JSON API. |
| **Veracity** | Token-overlap scoring để lọc bài không liên quan. Unique index trên URL để loại duplicate. Language detection để đảm bảo xử lý đúng ngôn ngữ. |
| **Value** | AI enrichment tạo ra giá trị từ raw text: sentiment analysis, entity extraction, keyword extraction, risk assessment, tóm tắt tự động. |

### 4.2 Các pattern Big Data được áp dụng

#### Lambda Architecture (simplified)

```
                    ┌─────────────────┐
Raw Data ──────────►│   Kafka Topic   │
                    └────────┬────────┘
                             │
                    ┌────────▼────────┐
                    │ Stream Layer    │  ← Stream Processor (real-time)
                    │ (stream_proc)   │
                    └────────┬────────┘
                             │
                    ┌────────▼────────┐
                    │  Serving Layer  │  ← MongoDB + Flask Dashboard
                    │   (MongoDB)     │
                    └─────────────────┘
```

Dự án triển khai **Speed Layer** (stream processing) và **Serving Layer** của Lambda Architecture. Batch Layer không cần thiết ở quy mô MVP nhưng có thể thêm vào (xem mục 7).

#### Event-Driven Architecture

Toàn bộ pipeline được điều phối bởi events:
- `SESSION_COMPLETE` control message: báo hiệu collector đã hoàn thành.
- Session status transitions: mỗi thay đổi trạng thái là một event được persist vào MongoDB.
- Cooperative cancellation: workers subscribe vào session status để tự dừng khi cần.

#### Decoupled Microservices

Mỗi component có thể scale độc lập:
- Nhiều RSS collector chạy song song với các keyword khác nhau.
- Stream processor có thể chạy nhiều instance (cùng `group_id` → Kafka tự phân phối partitions).
- Dashboard hoàn toàn tách biệt với processing layer.

### 4.3 Công nghệ Big Data được sử dụng

| Công nghệ | Vai trò | Lý do chọn |
|---|---|---|
| **Apache Kafka** | Message broker, event streaming | Industry standard cho real-time data pipelines. Đảm bảo durability, fault-tolerance, scalability. |
| **MongoDB** | NoSQL document store | Schema-flexible phù hợp với dữ liệu không đồng nhất từ nhiều nguồn. Horizontal scaling với sharding. |
| **Docker Compose** | Container orchestration | Đảm bảo môi trường nhất quán, dễ deploy. |
| **Ollama (LLM)** | AI enrichment local | Xử lý NLP không cần gửi dữ liệu ra ngoài, phù hợp với dữ liệu nhạy cảm. |
| **trafilatura** | Web scraping | Thư viện chuyên dụng cho article extraction, tốt hơn BeautifulSoup cho báo điện tử. |
| **kafka-python** | Kafka client | Thư viện Python thuần, không cần JVM. |

---

## 5. Chi tiết triển khai

### 5.1 Cấu trúc thư mục

```
FinalProject/
├── docker-compose.yml          # Kafka + Zookeeper + MongoDB
├── requirements.txt            # Python dependencies
├── .env                        # Biến môi trường (API keys, config)
├── .env.example                # Template cấu hình
├── data/
│   └── sample_messages.json   # Dữ liệu mẫu cho offline testing
├── scripts/
│   ├── run_local.bat           # Script khởi động toàn bộ hệ thống (Windows)
│   ├── inspect_kafka.py        # Debug: kiểm tra Kafka topic
│   ├── dump_topic.py           # Debug: dump messages từ topic
│   ├── consumer_offsets.py     # Debug: kiểm tra consumer group offsets
│   ├── check_session_messages.py
│   ├── count_mongo_session_docs.py
│   ├── sample_data_loader.py
│   ├── test_cancellation.py
│   └── test_youtube_api_key.py
└── socialpulse/
    ├── __init__.py
    ├── collectors/
    │   ├── rss_collector.py    # Thu thập RSS feeds
    │   └── youtube_collector.py # Thu thập YouTube
    ├── kafka/
    │   ├── producer.py         # Kafka producer wrapper
    │   └── consumer.py         # Debug consumer
    ├── processing/
    │   └── stream_processor.py # Core pipeline worker
    ├── ai/
    │   ├── enrichment.py       # Ollama AI enrichment
    │   ├── language.py         # Language detection
    │   └── translation.py      # Vietnamese translation
    ├── scrapers/
    │   └── article_scraper.py  # trafilatura wrapper
    ├── database/
    │   └── mongo.py            # MongoDB singleton client
    ├── realtime/
    │   └── session.py          # Session lifecycle management
    └── dashboard/
        ├── app.py              # Flask application
        └── templates/
            └── index.html      # Single-page dashboard
```

### 5.2 Quản lý Session Lifecycle

Session là cơ chế trung tâm để đồng bộ hóa giữa các component:

```
new_search_session(keyword)
        │
        ▼
   status: SEARCHING
        │
        ▼ (RSS collector bắt đầu fetch feeds)
   status: FETCHING
        │
        ▼ (Stream processor nhận messages)
   status: PROCESSING / AI_PROCESSING
        │
        ├──► COMPLETED  (tất cả messages đã xử lý)
        ├──► NO_RESULTS (không có article nào)
        ├──► CANCELLED  (người dùng search keyword mới)
        └──► ERROR      (lỗi nghiêm trọng)
```

**Finalization logic:** Session chuyển sang COMPLETED khi:
```
(messages_processed + mongo_duplicates) >= messages_produced
AND collector_completed == True
```

### 5.3 Keyword Normalization và Search

Để đảm bảo tìm kiếm chính xác với tiếng Việt (có dấu), hệ thống normalize keyword trước khi lưu và tìm kiếm:

```python
"Giá Vàng" → normalize → "gia vang"
"VinFast"  → normalize → "vinfast"
"Xe điện"  → normalize → "xe dien"
```

Query MongoDB theo 3 tầng:
1. **Exact match** trên `search_keyword_normalized`
2. **Expansion match** (ví dụ: "vinfast" → ["vinfast", "vf", "xe dien"])
3. **Regex fallback** nếu 2 tầng trên không có kết quả

### 5.4 AI Enrichment Pipeline

```
Article text (max 6000 chars)
        │
        ▼
Ollama qwen3:1.7b
Prompt: "Analyze this Vietnamese news article.
         Return ONLY valid JSON with:
         summary, sentiment, topic, entities, keywords, risk_level"
        │
        ▼
Raw output (có thể có markdown fence ```json ... ```)
        │
        ▼ _strip_markdown_fence()
Clean JSON string
        │
        ▼ json.loads()
Structured data → MongoDB document
```

**Fallback:** Nếu JSON parse thất bại, tất cả fields trả về `None`/`[]` — article vẫn được lưu với metadata cơ bản.

---

## 6. Kết quả đạt được

### 6.1 Chức năng hoàn chỉnh

| Chức năng | Trạng thái |
|---|---|
| Thu thập RSS từ 7 báo Việt Nam | ✅ Hoàn chỉnh |
| Thu thập RSS từ 8 nguồn quốc tế (Google/Bing/Yahoo News) | ✅ Hoàn chỉnh |
| Thu thập YouTube videos + comments | ✅ Hoàn chỉnh (cần API key) |
| Kafka message broker | ✅ Hoàn chỉnh |
| Article scraping (trafilatura) | ✅ Hoàn chỉnh |
| Language detection | ✅ Hoàn chỉnh |
| Vietnamese translation (Ollama) | ✅ Hoàn chỉnh |
| AI Enrichment: summary, sentiment, topic, entities, keywords, risk | ✅ Hoàn chỉnh |
| MongoDB storage với unique index | ✅ Hoàn chỉnh |
| Real-time dashboard với auto-update | ✅ Hoàn chỉnh |
| Session lifecycle management | ✅ Hoàn chỉnh |
| Cooperative cancellation | ✅ Hoàn chỉnh |
| Sample mode (offline testing) | ✅ Hoàn chỉnh |
| Docker Compose infrastructure | ✅ Hoàn chỉnh |

### 6.2 Các bugs đã phát hiện và sửa

Trong quá trình phát triển, nhóm đã phát hiện và sửa các lỗi sau:

| # | Lỗi | Mức độ | Giải pháp |
|---|---|---|---|
| 1 | Kafka topic name mismatch (producer dùng `social_topic`, README dùng `socialpulse`) | 🔴 Critical | Thống nhất `social_topic` trong toàn bộ codebase |
| 2 | `RealProducer` thiếu `flush()` → `AttributeError` khi gửi SESSION_COMPLETE | 🔴 Critical | Thêm `def flush(self): self._p.flush()` |
| 3 | `DummyProducer` thiếu `flush()` → crash khi Kafka offline | 🟠 High | Thêm `def flush(self): pass` |
| 4 | MongoDB tạo `MongoClient` mới mỗi request → connection exhaustion | 🟠 High | Module-level singleton với cache |
| 5 | HTML card có 2 attribute `class` trên cùng `<div>` → toggle "Show original" không hoạt động | 🟠 High | Merge thành 1 class attribute |
| 6 | Ollama trả về markdown fence → `json.loads()` fail → enrichment trả về `None` | 🔴 Critical | Thêm `_strip_markdown_fence()` |
| 7 | Scrape fail không tăng counter → session không bao giờ COMPLETED | 🟠 High | Tăng `messages_processed` trước khi return |
| 8 | `subprocess.PIPE` không được đọc → pipe buffer đầy → collector treo | 🟠 High | Đổi sang `subprocess.DEVNULL` |
| 9 | `consumer_offsets.py` dùng `kafka.TopicPartition` chưa import → `NameError` | 🟡 Medium | Viết lại với `from kafka import TopicPartition` |
| 10 | Dashboard chỉ reload khi `articles_found > displayedCount` (không cập nhật real-time) | 🟠 High | Thêm `mongo_count` field, trigger reload ngay khi Mongo có docs mới |
| 11 | `pyspark` trong requirements (~300MB) không được dùng | 🟢 Low | Xóa khỏi requirements.txt |
| 12 | Docker Kafka chỉ có `localhost` listener → container khác không kết nối được | 🟡 Medium | Thêm dual listener (PLAINTEXT + PLAINTEXT_HOST) |
| 13 | `update_session_status()` gọi thêm MongoDB query sau mỗi update để log | 🟡 Medium | Dùng in-memory dict để log, bỏ query thừa |

### 6.3 Demo flow

1. Người dùng mở `http://localhost:5000`
2. Nhập keyword: `"VinFast"` → Click "Start Tracking"
3. Dashboard hiển thị overlay "Searching..."
4. RSS Collector bắt đầu fetch 7 feeds Việt Nam + 8 feeds quốc tế
5. Các articles liên quan được publish lên Kafka topic `social_topic`
6. Stream Processor consume, scrape full text, chạy AI enrichment
7. Dashboard tự động cập nhật mỗi 2 giây khi có articles mới
8. Mỗi article card hiển thị: tiêu đề (VI), sentiment badge, tóm tắt, entities, keywords, risk level, link gốc

---

## 7. Hạn chế và hướng phát triển

### 7.1 Hạn chế hiện tại

#### Về kiến trúc Big Data

| Hạn chế | Mô tả |
|---|---|
| **Không có Batch Layer** | Chỉ có Speed Layer. Không có khả năng reprocess historical data hay tính toán aggregate theo thời gian dài. |
| **Kafka single broker** | Chỉ 1 broker, không có replication. Nếu broker down, toàn bộ pipeline dừng. |
| **MongoDB single node** | Không có replica set hay sharding. Không đảm bảo high availability. |
| **Stream processor single instance** | Chỉ 1 consumer instance. Không tận dụng được Kafka partition parallelism. |
| **Không có schema registry** | Không có Avro/Protobuf schema validation cho Kafka messages. |

#### Về tính năng

| Hạn chế | Mô tả |
|---|---|
| **Không có Reddit collector** | `.env.example` có `REDDIT_CLIENT_ID/SECRET` nhưng chưa implement. |
| **Keyword expansion hạn chế** | `_EXPANSION_MAP` chỉ có 2 từ (`xang`, `vinfast`). |
| **Phụ thuộc Ollama local** | AI enrichment cần Ollama chạy trên máy. Không có fallback khi Ollama offline. |
| **Scraper bị block** | `trafilatura` không xử lý được paywall hay anti-bot protection. |
| **Không có rate limiting** | Dashboard không giới hạn số lần search, có thể spam subprocess. |
| **Session state in-memory** | Nếu restart stream processor, session state trong RAM bị mất (MongoDB vẫn còn). |

### 7.2 Hướng phát triển

#### Ngắn hạn (có thể implement ngay)

1. **Reddit Collector**: Dùng `praw` library với `REDDIT_CLIENT_ID/SECRET` đã có trong `.env.example`.

2. **Mở rộng keyword expansion**: Thêm nhiều từ khóa vào `_EXPANSION_MAP` hoặc dùng Vietnamese WordNet.

3. **Rate limiting**: Thêm `flask-limiter` để giới hạn `/api/search` (ví dụ: 1 request/10 giây).

4. **Trend chart**: Thêm biểu đồ sentiment theo thời gian trên dashboard dùng Chart.js.

5. **Export**: Thêm endpoint `/api/export?keyword=...&format=csv` để xuất dữ liệu.

#### Trung hạn (cần thêm infrastructure)

6. **Kafka Cluster**: Tăng lên 3 brokers với replication factor = 2 để đảm bảo fault-tolerance.

7. **Multiple Stream Processor instances**: Tăng số partitions của Kafka topic và chạy nhiều consumer instances để xử lý song song.

8. **Apache Spark Batch Layer**: Thêm Spark job chạy định kỳ (daily) để:
   - Tính trending keywords theo ngày/tuần
   - Aggregate sentiment statistics
   - Detect emerging topics

9. **MongoDB Replica Set**: Cấu hình 3-node replica set để đảm bảo high availability.

10. **Elasticsearch**: Thêm Elasticsearch để full-text search và analytics nhanh hơn MongoDB.

#### Dài hạn (production-ready)

11. **Apache Flink thay Stream Processor**: Flink cung cấp exactly-once semantics, windowing, và stateful stream processing mạnh hơn.

12. **Grafana + Prometheus**: Monitoring và alerting cho toàn bộ pipeline.

13. **Kubernetes**: Container orchestration để auto-scaling.

14. **Fine-tuned Vietnamese NLP model**: Thay Ollama general-purpose bằng model được fine-tune cho tiếng Việt (PhoBERT, ViT5...).

---

## 8. Hướng dẫn cài đặt và chạy

### 8.1 Yêu cầu hệ thống

- Python 3.10+
- Docker Desktop
- Ollama (https://ollama.ai) với models: `qwen3:1.7b`, `llama3.2:3b`
- (Tùy chọn) YouTube Data API v3 key

### 8.2 Cài đặt

```bash
# 1. Clone project
git clone <repo_url>
cd FinalProject

# 2. Tạo virtual environment
python -m venv venv
venv\Scripts\activate          # Windows
# source venv/bin/activate     # Linux/Mac

# 3. Cài dependencies
pip install -r requirements.txt

# 4. Cấu hình môi trường
copy .env.example .env
# Chỉnh sửa .env: thêm YOUTUBE_API_KEY nếu có

# 5. Khởi động Kafka + MongoDB
docker-compose up -d

# 6. Pull Ollama models
ollama pull qwen3:1.7b
ollama pull llama3.2:3b
```

### 8.3 Chạy hệ thống

#### Cách 1: Script tự động (Windows)

```bat
scripts\run_local.bat
```

Script này tự động khởi động:
- Stream Processor (production mode)
- Dashboard Flask

#### Cách 2: Chạy thủ công từng component

**Terminal 1 — Stream Processor:**
```bash
python -m socialpulse.processing.stream_processor \
  --mode production \
  --kafka-servers localhost:9092 \
  --kafka-topic social_topic
```

**Terminal 2 — Dashboard:**
```bash
python -m socialpulse.dashboard.app
```

**Truy cập dashboard:** `http://localhost:5000`

#### Cách 3: Sample mode (không cần Kafka/Ollama)

```bash
# Chạy stream processor với dữ liệu mẫu
python -m socialpulse.processing.stream_processor --mode sample

# Khởi động dashboard
python -m socialpulse.dashboard.app
```

### 8.4 Biến môi trường

| Biến | Mặc định | Mô tả |
|---|---|---|
| `YOUTUBE_API_KEY` | (trống) | YouTube Data API v3 key |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `social_topic` | Kafka topic name |
| `MONGO_URI` | `mongodb://localhost:27017` | MongoDB connection string |
| `MONGO_DB_NAME` | `socialpulse` | MongoDB database name |
| `MONGO_COLLECTION` | `articles` | MongoDB collection name |
| `DASHBOARD_PORT` | `5000` | Flask server port |
| `AI_TIMEOUT_S` | `120` | Timeout cho Ollama calls (giây) |
| `MAX_ARTICLE_CHARS` | `6000` | Giới hạn ký tự gửi vào AI |
| `LOCAL_MATCH_THRESHOLD` | `12` | Ngưỡng kích hoạt global fallback |
| `MONGO_UNIQUE_URL_INDEX` | `true` | Bật/tắt unique index trên URL |

### 8.5 Debug tools

```bash
# Kiểm tra Kafka topics
docker exec -it finalproject-kafka-1 kafka-topics \
  --bootstrap-server localhost:9092 --list

# Xem messages trong topic
python scripts/dump_topic.py

# Kiểm tra consumer group offsets
python scripts/consumer_offsets.py

# Kiểm tra MongoDB
python scripts/count_mongo_session_docs.py

# Debug MongoDB qua dashboard
curl http://localhost:5000/api/debug/mongo
```

---

## 9. Kết luận

### 9.1 Đánh giá tổng thể

SocialPulse là một dự án Big Data có chiều sâu kỹ thuật, thể hiện rõ ràng các đặc trưng của hệ thống xử lý dữ liệu lớn theo thời gian thực:

**Điểm mạnh:**
- Áp dụng đúng kiến trúc streaming pipeline với Apache Kafka làm message broker trung tâm — đây là công nghệ industry-standard cho Big Data real-time.
- Pipeline end-to-end hoàn chỉnh: từ thu thập dữ liệu thô → xử lý → AI enrichment → lưu trữ → hiển thị.
- Tích hợp AI/LLM (Ollama) vào pipeline Big Data — xu hướng hiện đại của ngành.
- Xử lý đa ngôn ngữ (Việt + Anh) với language detection và auto-translation.
- Session lifecycle management phức tạp với cooperative cancellation — đảm bảo tính nhất quán dữ liệu.
- Containerization với Docker Compose — dễ deploy và reproduce.
- Nhiều cơ chế fault-tolerance: retry logic, fallback producer, graceful error handling.

**Điểm cần cải thiện:**
- Chưa có Batch Layer (Apache Spark) để xử lý historical data và aggregate analytics.
- Kafka single broker, MongoDB single node — chưa đảm bảo high availability cho production.
- Phụ thuộc Ollama local — cần kết nối internet hoặc máy mạnh để chạy LLM.

### 9.2 Bài học kinh nghiệm

1. **Decoupling là chìa khóa**: Kafka cho phép collector và stream processor phát triển độc lập, scale độc lập, và fail độc lập mà không ảnh hưởng nhau.

2. **Schema consistency quan trọng**: Lỗi Kafka topic name mismatch (`social_topic` vs `socialpulse`) là ví dụ điển hình về tầm quan trọng của schema registry và configuration management trong distributed systems.

3. **Observability từ đầu**: Việc thêm logging chi tiết (session counters, Kafka offsets, MongoDB counts) giúp debug pipeline phức tạp hiệu quả hơn nhiều so với trial-and-error.

4. **LLM output không đáng tin cậy**: Ollama đôi khi trả về markdown fence thay vì JSON thuần — cần defensive parsing (`_strip_markdown_fence`) trong mọi AI integration.

5. **Real-time UI cần event-driven**: Polling đơn giản (`setInterval`) không đủ — cần kết hợp với server-side state (`mongo_count`) để trigger reload đúng lúc.

### 9.3 Kết luận

Dự án SocialPulse đã xây dựng thành công một hệ thống Social Listening theo thời gian thực với đầy đủ các thành phần của một Big Data pipeline: **thu thập (Ingest) → truyền tải (Kafka) → xử lý (Stream Processing) → lưu trữ (MongoDB) → hiển thị (Dashboard)**. Hệ thống thể hiện khả năng xử lý dữ liệu đa nguồn, đa ngôn ngữ, với AI enrichment tự động và giao diện cập nhật real-time.

Mặc dù còn một số hạn chế về scalability và high availability ở quy mô production, dự án đã chứng minh được tính khả thi của kiến trúc streaming pipeline cho bài toán Social Listening — một ứng dụng thực tế và có giá trị của Big Data.

---

## Tài liệu tham khảo

1. Apache Kafka Documentation — https://kafka.apache.org/documentation/
2. MongoDB Documentation — https://www.mongodb.com/docs/
3. trafilatura: Web Scraping Tool — https://trafilatura.readthedocs.io/
4. Ollama — Local LLM Runtime — https://ollama.ai/
5. feedparser — Universal Feed Parser — https://feedparser.readthedocs.io/
6. langdetect — Language Detection Library — https://pypi.org/project/langdetect/
7. Confluent Platform (cp-kafka Docker image) — https://hub.docker.com/r/confluentinc/cp-kafka
8. YouTube Data API v3 — https://developers.google.com/youtube/v3
9. Flask Documentation — https://flask.palletsprojects.com/
10. kafka-python Documentation — https://kafka-python.readthedocs.io/
11. Marz, N. & Warren, J. (2015). *Big Data: Principles and best practices of scalable real-time data systems*. Manning Publications.
12. Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly Media.

---

*Báo cáo được tạo tự động từ source code của dự án SocialPulse.*
*Ngày tạo: 28/05/2026*
