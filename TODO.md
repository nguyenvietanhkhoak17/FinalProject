# TODO - SocialPulse pipeline debug (Kafka → Consumer → Mongo → Flask)

## Step 1 (DONE soon after approval)
- Add detailed logging in `socialpulse/processing/stream_processor.py`:
  - log incoming `msg.value` keys and raw payload (truncated)
  - log extracted url candidates (`url`, `origin_link`, `link`, `guid`)
  - log explicit skip reason: `SKIPPED: missing url` when dropping

## Step 2
- Implement URL fallback in `process_message()`:
  - if `url` missing, try `origin_link`, then `link`, then `guid`
  - only return early when no URL after fallback

## Step 3
- Improve Mongo insertion observability in `process_message()`:
  - log `MONGO_DB_NAME`, `MONGO_COLLECTION`
  - after `collection.insert_one(doc)`, log `Mongo document count`

## Step 4
- Ensure unique index on url is non-fatal / temporarily disabled via env:
  - `MONGO_UNIQUE_URL_INDEX=false`

## Step 5
- Unify Kafka topic names across pipeline (root cause producer != consumer):
  - single source of truth: `socialpulse`
  - ensure collectors/stream processor/run scripts always publish/consume `socialpulse`

## Step 6 (verification)
- Restart consumer and verify:
  - consumer log shows `Kafka topic: socialpulse`
  - `Mongo document count (after insert)=...`

## Step 7 (Kafka verification)
- Check real data in Kafka topics:
  - `docker exec -it finalproject-kafka-1 kafka-topics --bootstrap-server localhost:9092 --list`
  - `docker exec -it finalproject-kafka-1 kafka-console-consumer --bootstrap-server localhost:9092 --topic socialpulse --from-beginning`

