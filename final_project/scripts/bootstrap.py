import json
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic
from common import BUCKET, ROOT, ch, exists, get, now, put, query, s3


def main():
    import os
    try:
        s3().head_bucket(Bucket=BUCKET)
    except s3().exceptions.ClientError:
        s3().create_bucket(Bucket=BUCKET)
    for name in ('catalogue.jsonl', 'manifest.json'):
        target = 'static/' + name
        body = (Path(ROOT) / 'data/fixture' / name).read_bytes()
        if exists(target):
            if get(target) != body:
                raise ValueError('В бакете другой набор данных')
        else:
            put(target, body)
    admin = AdminClient({'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP']})
    topics = [NewTopic(name, num_partitions=1, replication_factor=1)
              for name in ('cinema.events', 'cinema.profile_changes')]
    for future in admin.create_topics(topics).values():
        try:
            future.result()
        except Exception as error:
            if 'TOPIC_ALREADY_EXISTS' not in str(error):
                raise
    for statement in (Path(ROOT) / 'sql/ddl.sql').read_text().split(';'):
        if statement.strip():
            ch(statement)
    if not query('SELECT * FROM cinema.commits LIMIT 1'):
        ch('INSERT INTO cinema.commits', [dict(commit_id=1, days=[], generations=[],
            boundary='2026-01-01 00:00:00', run_id='bootstrap', committed_at=now())])
    print(json.dumps({'ready': True, 'bucket': BUCKET}))


if __name__ == '__main__':
    main()
