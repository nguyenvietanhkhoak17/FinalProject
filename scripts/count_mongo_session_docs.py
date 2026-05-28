import requests
from pymongo import MongoClient
import json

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

client = MongoClient('mongodb://localhost:27017')
db = client['socialpulse']
col = db['articles']
count = col.count_documents({'session_id': session_id})
print(json.dumps({'session_id': session_id, 'mongo_count': count}, indent=2, ensure_ascii=False))
