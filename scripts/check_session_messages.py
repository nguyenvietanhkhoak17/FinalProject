import json
import requests
from kafka import KafkaConsumer

SERVERS = 'localhost:9092'
TOPIC = 'social_topic'
API = 'http://localhost:5000/api/active_session'

try:
    r = requests.get(API, timeout=5)
    r.raise_for_status()
    data = r.json()
except Exception as e:
    print(json.dumps({'error': f'api_error:{e}'}))
    raise SystemExit(1)

session_id = data.get('session_id')
print(json.dumps({'active_session': data}, indent=2, ensure_ascii=False))

c = KafkaConsumer(TOPIC, bootstrap_servers=SERVERS, auto_offset_reset='earliest', consumer_timeout_ms=5000)
count = 0
recent = []
for msg in c:
    try:
        v = msg.value.decode('utf-8')
        obj = json.loads(v)
    except Exception:
        obj = None
    if isinstance(obj, dict) and obj.get('session_id') == session_id:
        count += 1
        recent.append({'offset': msg.offset, 'url': obj.get('url'), 'title': obj.get('title'), 'timestamp': obj.get('timestamp')})
        if len(recent) >= 10:
            break

print(json.dumps({'session_id': session_id, 'matching_messages': count, 'recent': recent}, indent=2, ensure_ascii=False))
