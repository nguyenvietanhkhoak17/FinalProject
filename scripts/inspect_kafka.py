from kafka import KafkaAdminClient, KafkaConsumer
import json

SERVERS = 'localhost:9092'
TOPIC = 'social_topic'

out = {"servers": SERVERS, "topics": None, "topic_exists": False, "partitions": None, "sample_messages": 0, "errors": []}
try:
    admin = KafkaAdminClient(bootstrap_servers=SERVERS, request_timeout_ms=5000)
    out['topics'] = admin.list_topics()
except Exception as e:
    out['errors'].append(f'admin_error:{e}')

try:
    consumer = KafkaConsumer(bootstrap_servers=SERVERS, consumer_timeout_ms=2000)
    topics = consumer.topics()
    out['topic_exists'] = TOPIC in topics
    if out['topic_exists']:
        out['partitions'] = sorted(list(consumer.partitions_for_topic(TOPIC) or []))
        # count a few messages
        c = KafkaConsumer(TOPIC, bootstrap_servers=SERVERS, auto_offset_reset='earliest', consumer_timeout_ms=2000)
        count = 0
        for _ in c:
            count += 1
            if count >= 10:
                break
        out['sample_messages'] = count
except Exception as e:
    out['errors'].append(f'consumer_error:{e}')

print(json.dumps(out, indent=2))
