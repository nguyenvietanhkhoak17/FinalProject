import json
from kafka import KafkaConsumer

SERVERS = 'localhost:9092'
TOPIC = 'social_topic'

c = KafkaConsumer(TOPIC, bootstrap_servers=SERVERS, auto_offset_reset='earliest', consumer_timeout_ms=5000)
last = []
for msg in c:
    try:
        v = msg.value.decode('utf-8')
        try:
            obj = json.loads(v)
        except Exception:
            obj = v
        last.append({'offset': msg.offset, 'key': msg.key.decode('utf-8') if msg.key else None, 'value': obj, 'timestamp': msg.timestamp})
        if len(last) > 50:
            last.pop(0)
    except Exception as e:
        last.append({'error': str(e)})

print(json.dumps(last, indent=2, ensure_ascii=False))
