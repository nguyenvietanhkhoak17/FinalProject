from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
import json

SERVERS = 'localhost:9092'
TOPIC = 'social_topic'
GROUP = 'socialpulse_processor'

out = {'group': GROUP, 'topic': TOPIC, 'committed': None, 'end_offsets': None, 'errors': []}

try:
    consumer = KafkaConsumer(bootstrap_servers=SERVERS)
    partitions = consumer.partitions_for_topic(TOPIC)

    if partitions is None:
        out['errors'].append('no_partitions')
    else:
        parts = sorted(list(partitions))
        tps = [TopicPartition(TOPIC, p) for p in parts]

        # End offsets
        try:
            consumer.assign(tps)
            eo = consumer.end_offsets(tps)
            out['end_offsets'] = {f"{tp.topic}-{tp.partition}": eo[tp] for tp in eo}
        except Exception as e:
            out['errors'].append(f'end_offsets_err:{e}')

        # Committed offsets for consumer group
        try:
            admin = KafkaAdminClient(bootstrap_servers=SERVERS)
            group_offsets = admin.list_consumer_group_offsets(GROUP)
            out['committed'] = {f"{tp.topic}-{tp.partition}": str(offset) for tp, offset in group_offsets.items()}
        except Exception as e:
            out['errors'].append(f'committed_err:{e}')

        consumer.close()

except Exception as e:
    out['errors'].append(str(e))

print(json.dumps(out, indent=2, ensure_ascii=False))
