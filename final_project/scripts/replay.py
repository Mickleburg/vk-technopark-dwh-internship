import argparse
import json
import os
import time
from pathlib import Path

from confluent_kafka import Producer
from common import ROOT, exists, get, query, require, utc


def replay(from_arrival=None, until_arrival=None):
    dataset = Path(ROOT) / 'data/fixture'
    require(json.loads(get('static/manifest.json'))['dataset_id'] ==
            json.loads((dataset / 'manifest.json').read_text())['dataset_id'], 'Другой набор')
    producer = Producer({'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP'],
                         'enable.idempotence': True, 'acks': 'all'})
    offsets, errors, ids = {}, [], set()

    def delivered(error, message):
        if error:
            errors.append(str(error))
        else:
            key = (message.topic(), message.partition())
            offsets[key] = max(offsets.get(key, -1), message.offset())

    rows = []
    for name, topic in [('events', 'cinema.events'), ('profile_changes', 'cinema.profile_changes')]:
        for line in (dataset / (name + '.jsonl')).read_text(encoding='utf-8').splitlines():
            row = json.loads(line)
            arrival = utc(row['available_at'])
            if from_arrival and arrival < utc(from_arrival):
                continue
            if until_arrival and arrival >= utc(until_arrival):
                continue
            rows.append((arrival, topic, row))
    for _, topic, row in sorted(rows, key=lambda v: v[0]):
        producer.produce(topic, key=str(row['user_id']), value=json.dumps(row, ensure_ascii=False),
                         on_delivery=delivered)
        if topic == 'cinema.events':
            ids.add(row['event_id'])
        producer.poll(0)
    require(producer.flush(60) == 0 and not errors, 'Kafka не подтвердила отправку')
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        archived = all(exists(f'checkpoints/{topic}/{part}.json') and
                       json.loads(get(f'checkpoints/{topic}/{part}.json'))['offset'] >= offset
                       for (topic, part), offset in offsets.items())
        received = {r['event_id'] for r in query('SELECT event_id FROM cinema.events FINAL')}
        watermark = {int(r['_partition']): int(r['offset']) for r in query(
            'SELECT _partition, max(_offset) AS offset FROM cinema.events GROUP BY _partition')}
        consumed = all(watermark.get(part, -1) >= offset for (topic, part), offset in offsets.items()
                       if topic == 'cinema.events')
        if archived and consumed and ids <= received:
            result = dict(sent=len(rows), event_ids=len(ids), archived=True, clickhouse=True)
            print(json.dumps(result), flush=True)
            return result
        time.sleep(1)
    raise TimeoutError('Не завершилась загрузка Kafka → S3 / ClickHouse')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--from-arrival')
    parser.add_argument('--until-arrival')
    args = parser.parse_args()
    replay(args.from_arrival, args.until_arrival)
