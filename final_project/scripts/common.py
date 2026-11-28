import hashlib
import json
import os
from datetime import datetime, timezone
from functools import lru_cache
from urllib.request import Request, urlopen

import boto3
from botocore.exceptions import ClientError

BUCKET = os.environ.get('S3_BUCKET', 'cinema')
ROOT = '/opt/airflow'
TABLES = {'minutes': ['day', 'minute', 'content_id', 'views', 'watch_seconds'],
          'country': ['day', 'country', 'subscription_tier', 'views', 'watch_seconds'],
          'top5': ['day', 'content_id', 'views', 'rank'],
          'words': ['day', 'word', 'frequency']}
META = ['_dag_id', '_run_id', '_task_id', '_data_interval_start', '_data_interval_end',
        '_loaded_at', '_snapshot_id', '_generation']


def now():
    return datetime.now(timezone.utc)


def utc(value):
    return datetime.fromisoformat(str(value).replace('Z', '+00:00')).astimezone(timezone.utc)


def encode(value):
    if isinstance(value, datetime):
        return value.strftime('%Y-%m-%d %H:%M:%S')
    return str(value)


def dumps(value):
    return json.dumps(value, ensure_ascii=False, default=encode, sort_keys=True)


@lru_cache(maxsize=1)
def s3():
    return boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'])


def put(key, value):
    body = value if isinstance(value, bytes) else dumps(value).encode()
    s3().put_object(Bucket=BUCKET, Key=key, Body=body)


def get(key):
    return s3().get_object(Bucket=BUCKET, Key=key)['Body'].read()


def exists(key):
    try:
        s3().head_object(Bucket=BUCKET, Key=key)
        return True
    except ClientError as error:
        if error.response['Error']['Code'] in ('404', 'NoSuchKey', 'NotFound'):
            return False
        raise


def objects(prefix):
    for page in s3().get_paginator('list_objects_v2').paginate(Bucket=BUCKET, Prefix=prefix):
        yield from page.get('Contents', [])


def ch(sql, rows=None):
    if rows is not None:
        if not rows:
            return ''
        sql += ' FORMAT JSONEachRow\n' + '\n'.join(dumps(r) for r in rows)
    request = Request(os.environ['CLICKHOUSE_URL'] + '/?date_time_input_format=best_effort',
                      data=sql.encode('utf-8'))
    with urlopen(request, timeout=120) as response:
        return response.read().decode()


def query(sql):
    return [json.loads(line) for line in ch(sql + ' FORMAT JSONEachRow').splitlines()]


def run_key(ctx):
    digest = hashlib.sha256((ctx['dag_id'] + ':' + ctx['run_id']).encode()).hexdigest()[:24]
    return 'runs/' + digest


def require(condition, message):
    if not condition:
        raise ValueError(message)
