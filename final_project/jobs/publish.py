import json
import time
import uuid
from datetime import timedelta

from common import TABLES, ch, get, now, put, query, require, run_key, utc


def publish(ctx, fail_after=None):
    key = run_key(ctx)
    manifest = json.loads(get(key + '/marts.json'))
    require(all(ctx[name] == manifest['context'][name] for name in ('dag_id', 'run_id', 'start', 'end')),
            'Период публикации не совпал с проверенным результатом')
    checks = json.loads(get(key + '/checks.json'))
    require(checks['ok'] and checks['prefix'] == manifest['prefix'], 'Нет проверок этой версии витрин')
    generation = uuid.uuid4().hex
    counts = {}
    for i, name in enumerate(TABLES, 1):
        rows = [json.loads(line) for line in get(manifest['prefix'] + f'/exports/{name}.jsonl').splitlines()]
        for row in rows:
            row['_generation'] = generation
        ch('INSERT INTO cinema.batch_' + name, rows)
        counts[name] = len(rows)
        actual = query(f"SELECT count() AS n FROM cinema.batch_{name} WHERE _generation = '{generation}'")[0]
        require(int(actual['n']) == len(rows), 'Неполная загрузка ClickHouse')
        if fail_after == i:
            raise RuntimeError('Контрольный сбой до commit')
    old = query('SELECT * FROM cinema.commits ORDER BY commit_id DESC LIMIT 1')[0]
    mapping = dict(zip(old['days'], old['generations']))
    start, end = utc(ctx['start']), utc(ctx['end'])
    day = start
    while day < end:
        mapping[str(day.date())] = generation
        day += timedelta(days=1)
    frontier = utc('2026-01-01T00:00:00Z')
    while str(frontier.date()) in mapping:
        frontier += timedelta(days=1)
    require(frontier >= utc(old['boundary'].replace(' ', 'T') + 'Z'), 'T не должна уменьшаться')
    days = sorted(mapping)
    commit = dict(commit_id=max(time.time_ns(), int(old['commit_id']) + 1), days=days,
                  generations=[mapping[d] for d in days], boundary=frontier,
                  run_id=ctx['run_id'], committed_at=now())
    # Все таблицы и все сутки становятся видимыми одним INSERT указателя.
    ch('INSERT INTO cinema.commits', [commit])
    result = dict(generation=generation, counts=counts, boundary=frontier, commit=commit,
                  source=manifest['prefix'])
    put(key + '/publication.json', result)
    print(json.dumps(result, default=str), flush=True)
    return result
