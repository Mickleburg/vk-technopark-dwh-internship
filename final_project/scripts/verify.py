import json
import os
import time
from pathlib import Path
from urllib.parse import quote

import requests
from common import (BUCKET, ROOT, TABLES, dumps, get, now, objects, query, require,
                    run_key, s3, utc)
from oracle import reference
from replay import replay

DAG = 'cinema_dwh'
RESULTS = Path(ROOT) / 'results'
API = 'http://webserver:8080/api/v1'
HTTP = requests.Session()
HTTP.auth = (os.environ.get('AIRFLOW_USER', 'student'), os.environ.get('AIRFLOW_PASSWORD', 'student'))
VIEWS = dict(minutes='minutes', country='country_daily', top5='top5_daily', words='words_daily')
TASKS = ['freeze', 'prepare', 'history', 'marts', 'validate', 'publish']


def save(name, value):
    path = RESULTS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, default=str, indent=2) + '\n', encoding='utf-8')


def api(method, path, **kwargs):
    response = HTTP.request(method, API + path, timeout=60, **kwargs)
    response.raise_for_status()
    return response.json() if response.content else {}


def wait(check, label, seconds=2400):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = check()
        except (requests.ConnectionError, requests.Timeout):
            result = None
        if result:
            return result
        time.sleep(3)
    raise TimeoutError(label)


def runs():
    return api('GET', f'/dags/{DAG}/dagRuns?limit=100')['dag_runs']


def manual_run(run_id, conf):
    # У учебного DAG есть end_date; logical_date также должна быть внутри его диапазона.
    logical_date = now().replace(year=2026, month=1, day=2).isoformat()
    return api('POST', f'/dags/{DAG}/dagRuns', json=dict(
        dag_run_id=run_id, logical_date=logical_date, conf=conf))


def task_info(run):
    rid = quote(run['dag_run_id'], safe='')
    return api('GET', f'/dags/{DAG}/dagRuns/{rid}/taskInstances')['task_instances']


def finished(run_id):
    rows = [r for r in runs() if r['dag_run_id'] == run_id]
    if not rows:
        return None
    run = rows[0]
    require(run['state'] != 'failed', 'DAG завершился с ошибкой: ' + run_id)
    if run['state'] != 'success':
        return None
    tasks = task_info(run)
    require(len(tasks) == 6, 'Успешный DAG run не содержит шесть расчётных задач')
    if any(t['state'] != 'success' for t in tasks):
        return None
    return dict(run=run, tasks=tasks)


def canonical(rows, columns):
    normalized = []
    numeric = {'content_id', 'views', 'watch_seconds', 'rank', 'frequency', 'user_id'}
    for row in rows:
        value = {}
        for c in columns:
            v = row.get(c)
            if c in numeric and v is not None:
                v = int(v)
            if c in ('minute', 'valid_from', 'valid_to') and v is not None:
                v = utc(v).strftime('%Y-%m-%d %H:%M:%S')
            value[c] = v
        normalized.append(dumps(value))
    return sorted(normalized)


def current():
    return {name: query('SELECT * FROM cinema.' + view) for name, view in VIEWS.items()}


def compare(actual, expected):
    for name, columns in TABLES.items():
        require(canonical(actual[name], columns) == canonical(expected[name], columns),
                'Не совпала витрина с независимым oracle: ' + name)


def report_matches(late=False):
    expected, _ = reference('2026-01-01T00:00:00Z', '2026-01-04T00:00:00Z', late=late)
    actual = query('SELECT * FROM cinema.report ORDER BY minute, content_id')
    columns = ['minute', 'content_id', 'views', 'watch_seconds']
    require(canonical(actual, columns) == canonical(expected['minutes'], columns), 'Неверный общий отчёт')
    return actual


def export_run(label, ctx):
    prefix = run_key(ctx)
    for obj in objects(prefix + '/'):
        relative = obj['Key'][len(prefix) + 1:]
        path = RESULTS / label / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        s3().download_file(BUCKET, obj['Key'], str(path))


def check_history(ctx, late=False):
    _, expected = reference(ctx['start'], ctx['end'], late)
    manifest = json.loads(get(run_key(ctx) + '/history.json'))
    actual = [json.loads(line) for line in get(manifest['prefix'] + '/exports/profiles.jsonl').splitlines()]
    columns = ['user_id', 'country', 'subscription_tier', 'valid_from', 'valid_to', 'is_current']
    require(canonical(actual, columns) == canonical(expected, columns), 'SCD2 не совпала с oracle')
    return actual


def ctx_for(run):
    base = dict(dag_id=DAG, run_id=run['dag_run_id'])
    return json.loads(get(run_key(base) + '/snapshot.json'))['context']


def frontier():
    return query('SELECT boundary FROM cinema.commits ORDER BY commit_id DESC LIMIT 1')[0]['boundary']


def main():
    def ready():
        try:
            return api('GET', f'/dags/{DAG}')
        except requests.RequestException:
            return None
    wait(ready, 'Airflow не готов', seconds=300)
    require(not runs(), 'Проверка рассчитана на новый стенд; результаты прошлых запусков уже есть')
    save('replay_initial.json', replay(until_arrival='2026-01-04T00:00:00Z'))
    api('PATCH', f'/dags/{DAG}', json={'is_paused': False})

    scheduled = []
    for day in ['2026-01-01', '2026-01-02', '2026-01-03']:
        def completed_day():
            candidates = [r for r in runs() if r['run_type'] == 'scheduled'
                          and r['data_interval_start'].startswith(day)]
            return finished(candidates[0]['dag_run_id']) if candidates else None
        result = wait(completed_day, 'Не завершился scheduled run за ' + day)
        scheduled.append(result)
        context = ctx_for(result['run'])
        if day == '2026-01-01':
            require(frontier() == '2026-01-02 00:00:00', 'Неверная первая T')
            save('mixed_report.json', report_matches())
            save('mixed_boundary.json', {'T': frontier(), 'batch_day': day, 'realtime_days': ['2026-01-02', '2026-01-03']})
        check_history(context)
        export_run('initial/' + day, context)
        print('scheduled success ' + day, flush=True)
    save('airflow_initial.json', scheduled)
    expected, _ = reference('2026-01-01T00:00:00Z', '2026-01-04T00:00:00Z')
    before = current()
    compare(before, expected)
    save('before_repeat.json', before)
    original = ctx_for(scheduled[0]['run'])
    frozen = get(run_key(original) + '/snapshot.json')
    old_tries = {t['task_id']: t['try_number'] for t in scheduled[0]['tasks']}
    api('POST', f'/dags/{DAG}/clearTaskInstances', json=dict(dag_run_id=original['run_id'],
        task_ids=TASKS, dry_run=False, reset_dag_runs=True, only_failed=False, only_running=False))

    def repeated():
        info = finished(original['run_id'])
        if info and all(t['try_number'] > old_tries[t['task_id']] for t in info['tasks']):
            return info
        return None
    after_run = wait(repeated, 'Не завершился повтор')
    after = current()
    compare(after, expected)
    for name, columns in TABLES.items():
        require(canonical(before[name], columns) == canonical(after[name], columns), 'Повтор изменил бизнес-поля')
        other_before = [r for r in before[name] if r['day'] != '2026-01-01']
        other_after = [r for r in after[name] if r['day'] != '2026-01-01']
        require(sorted(dumps(r) for r in other_before) == sorted(dumps(r) for r in other_after),
                'Повтор изменил другие даты или их метаполя')
    require(frozen == get(run_key(original) + '/snapshot.json'), 'Повтор изменил входной срез')
    check_history(original)
    export_run('repeat', original)
    save('airflow_repeat.json', after_run)
    save('after_repeat.json', after)
    print('repeat: same business fields, same snapshot, other dates unchanged', flush=True)

    save('replay_late.json', replay(from_arrival='2026-01-04T00:00:00Z'))
    run_id = 'late__' + str(time.time_ns())
    manual_run(run_id, {'start': '2026-01-01T00:00:00Z', 'end': '2026-01-04T00:00:00Z'})
    late_run = wait(lambda: finished(run_id), 'Не завершился пересчёт поздних данных')
    late_ctx = ctx_for(late_run['run'])
    wanted, _ = reference(late_ctx['start'], late_ctx['end'], late=True)
    final = current()
    compare(final, wanted)
    require(json.loads(frozen)['snapshot_id'] != json.loads(get(run_key(late_ctx) + '/snapshot.json'))['snapshot_id'],
            'Пересчёт должен увидеть новый срез')
    history_rows = check_history(late_ctx, late=True)
    report = report_matches(late=True)
    require(sum(int(r['views']) for r in before['minutes']) == 19, 'Контроль: было 19 просмотров')
    require(sum(int(r['views']) for r in final['minutes']) == 20, 'Контроль: стало 20 просмотров')
    require(sum(int(r['watch_seconds']) for r in final['minutes']) == 3141, 'Контроль: 3141 секунда')

    # Повторная отправка всего Kafka-потока не меняет показатели и текущий пакетный результат.
    save('replay_duplicate.json', replay())
    require(report_matches(late=True) == report, 'Дубли изменили общий отчёт')
    real = query('SELECT * FROM cinema.realtime_minutes')
    require(canonical(real, ['minute', 'content_id', 'views', 'watch_seconds']) ==
            canonical(wanted['minutes'], ['minute', 'content_id', 'views', 'watch_seconds']),
            'Дубли завысили оперативные показатели')

    # Искусственный сбой между загрузкой первой таблицы и публикацией указателя.
    from publish import publish
    commit_before = query('SELECT count() AS n FROM cinema.commits')[0]['n']
    try:
        publish(late_ctx, fail_after=1)
    except RuntimeError as error:
        require(str(error) == 'Контрольный сбой до commit', 'Неожиданная ошибка публикации')
    else:
        raise ValueError('Ожидался контрольный сбой')
    require(query('SELECT count() AS n FROM cinema.commits')[0]['n'] == commit_before, 'Сбой создал commit')
    for name, rows in current().items():
        require(sorted(dumps(r) for r in rows) == sorted(dumps(r) for r in final[name]),
                'Частичная публикация изменила видимые таблицы')
    require(report_matches(late=True) == report, 'Частичная публикация изменила отчёт')
    publish(late_ctx)
    compare(current(), wanted)

    export_run('late', late_ctx)
    save('airflow_late.json', late_run)
    save('final_tables.json', current())
    save('final_history.json', history_rows)
    save('final_report.json', report_matches(late=True))
    save('commits.json', query('SELECT * FROM cinema.commits ORDER BY commit_id'))
    save('summary.json', dict(ok=True, scheduled_runs=3, repeated_same_run=True, frozen_input=True,
        business_fields_equal=True, other_dates_unchanged=True, rdd_dataframe_equal=True,
        oracle_equal=True, late_profile_applied=True, duplicate_delivery_safe=True,
        partial_publication_safe=True, boundary=frontier(), initial_views=19, final_views=20,
        final_watch_seconds=3141, history_versions=len(history_rows),
        rows={name: len(rows) for name, rows in current().items()}))
    from edge_checks import main as check_empty
    check_empty()
    print('ALL CHECKS PASSED', flush=True)


if __name__ == '__main__':
    main()
