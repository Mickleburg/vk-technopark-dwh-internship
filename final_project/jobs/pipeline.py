import hashlib
import json
import re
import tempfile
import uuid
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from common import (BUCKET, META, TABLES, dumps, get, now, objects, put, require,
                    run_key, s3, utc)

EVENT = ('event_id string, event_time timestamp, user_id long, event_type string, '
         'content_id long, watch_time_seconds long, query string, available_at timestamp')
PROFILE = ('change_id string, user_id long, effective_at timestamp, country string, '
           'subscription_tier string, available_at timestamp')
CATALOGUE = 'content_id long, category string, duration_seconds long'


def bounds(ctx):
    start, end = utc(ctx['start']), utc(ctx['end'])
    require(start < end and all(v.hour == v.minute == v.second == v.microsecond == 0
                              for v in (start, end)), 'Нужен интервал полных суток UTC')
    require(start >= utc('2026-01-01T00:00:00Z'), 'Период раньше начала набора')
    return start.replace(tzinfo=None), end.replace(tzinfo=None)


def freeze(ctx):
    from common import exists
    bounds(ctx)
    key = run_key(ctx) + '/snapshot.json'
    if exists(key):
        old = json.loads(get(key))
        require(old['context']['start'] == ctx['start'] and old['context']['end'] == ctx['end'],
                'Нельзя менять период существующего запуска')
        return key
    files = [dict(key=o['Key'], etag=o['ETag']) for o in objects('raw/')]
    for name in ('catalogue.jsonl', 'manifest.json'):
        path = 'static/' + name
        head = s3().head_object(Bucket=BUCKET, Key=path)
        files.append(dict(key=path, etag=head['ETag']))
    files.sort(key=lambda v: v['key'])
    snapshot_id = hashlib.sha256(dumps(files).encode()).hexdigest()
    put(key, dict(snapshot_id=snapshot_id, files=files, context=ctx, frozen_at=now()))
    return key


def session():
    spark = (SparkSession.builder.master('local[1]').appName('cinema-final')
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.sql.shuffle.partitions', '1')
             .config('spark.default.parallelism', '1')
             .config('spark.sql.adaptive.enabled', 'false')
             .config('spark.sql.codegen.wholeStage', 'false')
             .config('spark.ui.enabled', 'false')
             .config('spark.ui.showConsoleProgress', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    return spark


def download_snapshot(ctx, folder):
    manifest = json.loads(get(run_key(ctx) + '/snapshot.json'))
    paths = {'events': [], 'profiles': [], 'catalogue': []}
    for i, item in enumerate(manifest['files']):
        response = s3().get_object(Bucket=BUCKET, Key=item['key'])
        require(response['ETag'] == item['etag'], 'Изменился зафиксированный вход')
        path = folder / f'{i}.jsonl'
        path.write_bytes(response['Body'].read())
        if item['key'].startswith('raw/cinema.events/'):
            paths['events'].append(str(path))
        elif item['key'].startswith('raw/cinema.profile_changes/'):
            paths['profiles'].append(str(path))
        elif item['key'] == 'static/catalogue.jsonl':
            paths['catalogue'].append(str(path))
    return manifest, paths


def read_json(spark, paths, schema):
    if not paths:
        return spark.createDataFrame([], schema)
    return spark.read.schema(schema).option('mode', 'FAILFAST').json(paths)


def no_nulls(df, nullable=()):
    condition = ' OR '.join(f'`{c}` IS NULL' for c in df.columns if c not in nullable)
    require(df.filter(condition).limit(1).count() == 0, 'NULL в обязательных полях')


def unique(df, keys):
    require(df.groupBy(*keys).count().filter('count > 1').limit(1).count() == 0,
            'Неуникальный ключ: ' + ', '.join(keys))


def clean(df, key, business):
    conflict = df.groupBy(key).agg(F.countDistinct(F.struct(*business)).alias('states'))
    require(conflict.filter('states > 1').limit(1).count() == 0, 'Разные сообщения с одним ID')
    w = Window.partitionBy(key).orderBy('available_at')
    return df.withColumn('_n', F.row_number().over(w)).filter('_n = 1').drop('_n')


def metadata(df, ctx, generation, loaded_at):
    snapshot = json.loads(get(run_key(ctx) + '/snapshot.json'))
    start, end = bounds(ctx)
    values = dict(_dag_id=ctx['dag_id'], _run_id=ctx['run_id'], _task_id=ctx['task_id'],
                  _data_interval_start=start, _data_interval_end=end,
                  _loaded_at=loaded_at, _snapshot_id=snapshot['snapshot_id'], _generation=generation)
    for name, value in values.items():
        df = df.withColumn(name, F.lit(value))
    return df


def save(ctx, stage, frames):
    generation = uuid.uuid4().hex
    prefix = run_key(ctx) + f'/{stage}/{generation}'
    loaded_at = now().replace(tzinfo=None)
    summary = {}
    with tempfile.TemporaryDirectory() as temp:
        for name, df in frames.items():
            df = metadata(df, ctx, generation, loaded_at).cache()
            path = Path(temp) / name
            summary[name] = df.count()
            df.write.mode('error').parquet(str(path))
            for file in path.glob('*.parquet'):
                s3().upload_file(str(file), BUCKET, f'{prefix}/{name}/{file.name}')
            export = Path(temp) / f'{name}.jsonl'
            with export.open('w', encoding='utf-8') as target:
                for row in df.toJSON().toLocalIterator():
                    target.write(row + '\n')
            s3().upload_file(str(export), BUCKET, f'{prefix}/exports/{name}.jsonl')
            df.unpersist()
    result = dict(prefix=prefix, generation=generation, rows=summary, context=ctx)
    put(run_key(ctx) + f'/{stage}.json', result)
    print(dumps(result), flush=True)
    return result


def load(spark, ctx, stage, name, folder):
    manifest = json.loads(get(run_key(ctx) + f'/{stage}.json'))
    path = folder / stage / name
    path.mkdir(parents=True, exist_ok=True)
    for item in objects(manifest['prefix'] + '/' + name + '/'):
        s3().download_file(BUCKET, item['Key'], str(path / Path(item['Key']).name))
    return spark.read.parquet(str(path))


def prepare(spark, ctx, folder):
    _, paths = download_snapshot(ctx, folder)
    events = read_json(spark, paths['events'], EVENT)
    profiles = read_json(spark, paths['profiles'], PROFILE)
    catalogue = read_json(spark, paths['catalogue'], CATALOGUE)
    no_nulls(events, ['content_id', 'watch_time_seconds', 'query'])
    no_nulls(profiles)
    no_nulls(catalogue)
    require(events.filter("event_id = '' OR user_id < 0 OR event_type NOT IN ('view', 'search') "
            "OR (event_type = 'view' AND (content_id IS NULL OR content_id < 0 "
            "OR watch_time_seconds IS NULL OR watch_time_seconds < 0 OR query IS NOT NULL)) "
            "OR (event_type = 'search' AND (query IS NULL OR content_id IS NOT NULL "
            "OR watch_time_seconds IS NOT NULL))").limit(1).count() == 0, 'Неверное событие')
    require(profiles.filter("change_id = '' OR user_id < 0 OR country NOT IN ('RU','KZ','BY','AM') "
            "OR subscription_tier NOT IN ('basic','standard','premium')").limit(1).count() == 0,
            'Неверный профиль')
    require(catalogue.filter("content_id < 0 OR duration_seconds <= 0 OR category = ''")
            .limit(1).count() == 0, 'Неверный каталог')
    events = clean(events, 'event_id', [c for c in events.columns if c != 'available_at'])
    profiles = clean(profiles, 'change_id', [c for c in profiles.columns if c != 'available_at'])
    # Одинаковый effective_at допустим только с одинаковым полным состоянием.
    unique(profiles.select('user_id', 'effective_at', 'country', 'subscription_tier').distinct(),
           ['user_id', 'effective_at'])
    unique(catalogue, ['content_id'])
    start, end = bounds(ctx)
    events = events.filter((F.col('event_time') >= F.lit(start)) & (F.col('event_time') < F.lit(end)))
    profiles = profiles.filter(F.col('effective_at') < F.lit(end))
    return save(ctx, 'prepared', dict(events=events, profiles=profiles, catalogue=catalogue))


def history(spark, ctx, folder):
    p = load(spark, ctx, 'prepared', 'profiles', folder)
    p = p.select('user_id', 'effective_at', 'country', 'subscription_tier').distinct()
    w = Window.partitionBy('user_id').orderBy('effective_at')
    state = F.struct('country', 'subscription_tier')
    changes = (p.withColumn('_previous', F.lag(state).over(w))
               .filter(F.col('_previous').isNull() | ~state.eqNullSafe(F.col('_previous'))))
    result = (changes.withColumn('valid_to', F.lead('effective_at').over(w))
              .select('user_id', 'country', 'subscription_tier',
                      F.col('effective_at').alias('valid_from'), 'valid_to')
              .withColumn('is_current', F.col('valid_to').isNull()))
    return save(ctx, 'history', {'profiles': result})


def tokenize(value):
    # (?U) в Java включает Unicode whitespace, как Python re.split(r'\s+', ...).
    return re.split(r'\s+', value.lower())


def marts(spark, ctx, folder):
    e = load(spark, ctx, 'prepared', 'events', folder).selectExpr(*[v.split()[0] for v in EVENT.split(', ')])
    p = load(spark, ctx, 'history', 'profiles', folder).select(
        'user_id', 'country', 'subscription_tier', 'valid_from', 'valid_to')
    c = load(spark, ctx, 'prepared', 'catalogue', folder).select('content_id', 'category', 'duration_seconds')
    views = e.filter("event_type = 'view'").alias('e')
    profiles = F.broadcast(p).alias('p')
    condition = ((F.col('e.user_id') == F.col('p.user_id')) &
                 (F.col('e.event_time') >= F.col('p.valid_from')) &
                 (F.col('p.valid_to').isNull() | (F.col('e.event_time') < F.col('p.valid_to'))))
    joined = (views.join(F.broadcast(c), 'content_id', 'left').join(profiles, condition, 'left')
              .select('e.event_id', 'e.user_id', 'e.event_time', 'content_id', 'e.watch_time_seconds',
                      'category', 'duration_seconds', 'p.country', 'p.subscription_tier',
                      'p.valid_from', 'p.valid_to').withColumn('day', F.to_date('event_time'))).cache()
    no_nulls(joined, ['valid_to'])
    unique(joined, ['event_id'])
    require(joined.count() == views.count(), 'Каждому просмотру нужен ровно один JOIN')
    minutes = (joined.withColumn('minute', F.date_trunc('minute', 'event_time'))
               .groupBy('day', 'minute', 'content_id').agg(F.count('*').alias('views'),
                       F.sum('watch_time_seconds').alias('watch_seconds')))
    country = joined.groupBy('day', 'country', 'subscription_tier').agg(
        F.count('*').alias('views'), F.sum('watch_time_seconds').alias('watch_seconds'))
    counts = joined.groupBy('day', 'content_id').agg(F.count('*').alias('views'))
    order = Window.partitionBy('day').orderBy(F.desc('views'), 'content_id')
    top5 = counts.withColumn('rank', F.row_number().over(order)).filter('rank <= 5')
    searches = e.filter("event_type = 'search'")
    words = (searches.withColumn('day', F.to_date('event_time'))
             .withColumn('word', F.explode(F.split(F.lower('query'), r'(?U)\s+')))
             .filter(F.length('word') > 4).groupBy('day', 'word')
             .agg(F.count('*').alias('frequency')))
    # Обе реализации читают один prepared Parquet, полученный из frozen S3 snapshot.
    rdd_words = (searches.rdd.flatMap(lambda r: [((str(r.event_time.date()), word), 1)
                 for word in tokenize(r.query) if len(word) > 4]).reduceByKey(lambda a, b: a + b)
                 .map(lambda r: (r[0][0], r[0][1], r[1])).collect())
    rdd_counts = (views.rdd.map(lambda r: ((str(r.event_time.date()), r.content_id), 1))
                  .reduceByKey(lambda a, b: a + b)
                  .map(lambda r: (r[0][0], (r[0][1], r[1]))).groupByKey()
                  .flatMap(lambda r: [(r[0], content, count, i + 1)
                            for i, (content, count) in enumerate(sorted(r[1], key=lambda x: (-x[1], x[0]))[:5])])
                  .collect())
    df_words = [(str(r.day), r.word, r.frequency) for r in words.collect()]
    df_top5 = [(str(r.day), r.content_id, r.views, r.rank) for r in top5.collect()]
    require(sorted(rdd_words) == sorted(df_words), 'RDD/DataFrame: слова не совпали')
    require(sorted(rdd_counts) == sorted(df_top5), 'RDD/DataFrame: top5 не совпал')
    plan = joined._jdf.queryExecution().executedPlan().toString()
    put(run_key(ctx) + '/join_plan.txt', plan.encode())
    put(run_key(ctx) + '/rdd_dataframe.json', dict(words_equal=True, top5_equal=True,
        words=sorted(df_words), top5=sorted(df_top5)))
    result = save(ctx, 'marts', dict(minutes=minutes, country=country, top5=top5, words=words,
                                    joined=joined))
    joined.unpersist()
    return result


def validate(spark, ctx, folder):
    start, end = bounds(ctx)
    p = load(spark, ctx, 'history', 'profiles', folder)
    no_nulls(p, ['valid_to'])
    unique(p, ['user_id', 'valid_from'])
    w = Window.partitionBy('user_id').orderBy('valid_from')
    ordered = p.withColumn('_next', F.lead('valid_from').over(w))
    require(ordered.filter(~F.col('valid_to').eqNullSafe(F.col('_next'))
            | (F.col('valid_to') <= F.col('valid_from'))
            | (F.col('valid_from') >= F.lit(end))).limit(1).count() == 0, 'Пересечение SCD2')
    require(p.groupBy('user_id').agg(F.sum(F.col('is_current').cast('int')).alias('n'))
            .filter('n != 1').limit(1).count() == 0, 'Нужна одна текущая версия')
    require(p.filter(F.col('is_current') != F.col('valid_to').isNull()).limit(1).count() == 0,
            'Неверный is_current')
    ordered = p.withColumn('_previous', F.lag(F.struct('country', 'subscription_tier')).over(w))
    require(ordered.filter(F.struct('country', 'subscription_tier').eqNullSafe(F.col('_previous')))
            .limit(1).count() == 0, 'Лишняя версия SCD2')
    totals = {}
    summary = {}
    snapshot_id = json.loads(get(run_key(ctx) + '/snapshot.json'))['snapshot_id']
    for stage, name in [('history', 'profiles')] + [('marts', n) for n in [*TABLES, 'joined']]:
        df = load(spark, ctx, stage, name, folder)
        no_nulls(df, ['valid_to'] if name in ('profiles', 'joined') else [])
        stage_manifest = json.loads(get(run_key(ctx) + f'/{stage}.json'))
        require(df.filter((F.col('_run_id') != ctx['run_id'])
                | (F.col('_dag_id') != ctx['dag_id']) | (F.col('_snapshot_id') != snapshot_id)
                | (F.col('_task_id') != ('history' if stage == 'history' else 'marts'))
                | (F.col('_generation') != stage_manifest['generation'])
                | (F.col('_data_interval_start') != F.lit(start))
                | (F.col('_data_interval_end') != F.lit(end))).limit(1).count() == 0, 'Неверные метаполя')
        require(df.select('_loaded_at').distinct().count() <= 1, 'Разное время одной попытки')
        if name in TABLES:
            keys = {'minutes': ['day', 'minute', 'content_id'],
                    'country': ['day', 'country', 'subscription_tier'],
                    'top5': ['day', 'rank'], 'words': ['day', 'word']}[name]
            unique(df, keys)
            require(df.filter((F.col('day') < F.lit(start.date()))
                    | (F.col('day') >= F.lit(end.date()))).limit(1).count() == 0, 'Неверные сутки')
        if name in ('minutes', 'country'):
            total = df.agg(F.sum('views'), F.sum('watch_seconds')).first()
            totals[name] = [v or 0 for v in total]
        if name == 'joined':
            unique(df, ['event_id'])
            require(df.filter((F.col('event_time') < F.col('valid_from'))
                    | (F.col('valid_to').isNotNull() & (F.col('event_time') >= F.col('valid_to'))))
                    .limit(1).count() == 0, 'Неверный исторический JOIN')
        summary[name] = dict(rows=df.count(), metadata=[r.asDict() for r in df.groupBy(*META[:-3],
            '_snapshot_id', '_generation').agg(F.min('_loaded_at').alias('min_loaded_at'),
            F.max('_loaded_at').alias('max_loaded_at'), F.count('*').alias('rows')).collect()])
    require(totals['minutes'] == totals['country'], 'Не сходятся суммы витрин')
    manifest = json.loads(get(run_key(ctx) + '/marts.json'))
    checks = dict(ok=True, prefix=manifest['prefix'], summary=summary, totals=totals)
    put(run_key(ctx) + '/checks.json', checks)
    print(dumps(checks), flush=True)


def execute(stage, ctx):
    bounds(ctx)
    if stage == 'freeze':
        return freeze(ctx)
    spark = session()
    try:
        with tempfile.TemporaryDirectory() as temp:
            return globals()[stage](spark, ctx, Path(temp))
    finally:
        spark.stop()
