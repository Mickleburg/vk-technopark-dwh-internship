import os
import signal
from collections import defaultdict

from confluent_kafka import Consumer
from common import dumps, exists, now, put


def main():
    consumer = Consumer({'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP'],
                         'group.id': 's3-archive', 'auto.offset.reset': 'earliest',
                         'enable.auto.commit': False})
    consumer.subscribe(['cinema.events', 'cinema.profile_changes'])
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        while running:
            groups = defaultdict(list)
            for message in consumer.consume(num_messages=500, timeout=1):
                if message.error():
                    raise RuntimeError(message.error())
                groups[(message.topic(), message.partition())].append(message)
            for (topic, partition), messages in groups.items():
                import json
                first, last = messages[0].offset(), messages[-1].offset()
                key = f'raw/{topic}/{partition}/{first:020d}-{last:020d}.jsonl'
                # После сбоя объект с теми же offsets не перезаписываю.
                if not exists(key):
                    rows = []
                    for message in messages:
                        row = json.loads(message.value())
                        row.update(_topic=topic, _partition=partition, _offset=message.offset(),
                                   _ingested_at=now().isoformat())
                        rows.append(dumps(row))
                    put(key, ('\n'.join(rows) + '\n').encode())
                put(f'checkpoints/{topic}/{partition}.json', {'offset': last})
                print(f'archived {key}', flush=True)
            if groups:
                # Offset подтверждается только после успешной записи всех объектов в S3.
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


if __name__ == '__main__':
    main()
