CREATE DATABASE IF NOT EXISTS cinema;

CREATE TABLE IF NOT EXISTS cinema.kafka_events
(
    event_id String, event_time DateTime('UTC'), user_id UInt64, event_type String,
    content_id Nullable(UInt64), watch_time_seconds Nullable(UInt64), query Nullable(String),
    available_at DateTime('UTC')
)
ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092', kafka_topic_list = 'cinema.events',
    kafka_group_name = 'clickhouse-events', kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1, kafka_thread_per_consumer = 1,
    kafka_flush_interval_ms = 1000, date_time_input_format = 'best_effort';

CREATE TABLE IF NOT EXISTS cinema.events
(
    event_id String, event_time DateTime('UTC'), user_id UInt64, event_type String,
    content_id Nullable(UInt64), watch_time_seconds Nullable(UInt64), query Nullable(String),
    available_at DateTime('UTC'), _topic String, _partition UInt64, _offset UInt64,
    _loaded_at DateTime('UTC') DEFAULT now()
)
ENGINE = ReplacingMergeTree(_offset)
PARTITION BY toYYYYMM(event_time) ORDER BY event_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS cinema.consume_events TO cinema.events AS
SELECT event_id, event_time, user_id, event_type, content_id, watch_time_seconds,
       query, available_at, _topic, toUInt64(_partition) AS _partition,
       _offset, now() AS _loaded_at
FROM cinema.kafka_events;

CREATE VIEW IF NOT EXISTS cinema.realtime_minutes AS
SELECT toStartOfMinute(event_time) AS minute, assumeNotNull(content_id) AS content_id,
       count() AS views, sum(assumeNotNull(watch_time_seconds)) AS watch_seconds
FROM cinema.events FINAL
WHERE event_type = 'view' AND content_id IS NOT NULL AND watch_time_seconds IS NOT NULL
GROUP BY minute, content_id;

CREATE TABLE IF NOT EXISTS cinema.batch_minutes
(
    day Date, minute DateTime('UTC'), content_id UInt64, views UInt64, watch_seconds UInt64,
    _dag_id String, _run_id String, _task_id String, _data_interval_start DateTime('UTC'),
    _data_interval_end DateTime('UTC'), _loaded_at DateTime('UTC'),
    _snapshot_id String, _generation String
)
ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, _generation, minute, content_id);

CREATE TABLE IF NOT EXISTS cinema.batch_country
(
    day Date, country String, subscription_tier String, views UInt64, watch_seconds UInt64,
    _dag_id String, _run_id String, _task_id String, _data_interval_start DateTime('UTC'),
    _data_interval_end DateTime('UTC'), _loaded_at DateTime('UTC'),
    _snapshot_id String, _generation String
)
ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, _generation, country, subscription_tier);

CREATE TABLE IF NOT EXISTS cinema.batch_top5
(
    day Date, content_id UInt64, views UInt64, rank UInt32,
    _dag_id String, _run_id String, _task_id String, _data_interval_start DateTime('UTC'),
    _data_interval_end DateTime('UTC'), _loaded_at DateTime('UTC'),
    _snapshot_id String, _generation String
)
ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, _generation, rank);

CREATE TABLE IF NOT EXISTS cinema.batch_words
(
    day Date, word String, frequency UInt64,
    _dag_id String, _run_id String, _task_id String, _data_interval_start DateTime('UTC'),
    _data_interval_end DateTime('UTC'), _loaded_at DateTime('UTC'),
    _snapshot_id String, _generation String
)
ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, _generation, word);

CREATE TABLE IF NOT EXISTS cinema.commits
(
    commit_id UInt64, days Array(Date), generations Array(String), boundary DateTime('UTC'),
    run_id String, committed_at DateTime('UTC')
)
ENGINE = MergeTree ORDER BY commit_id;

CREATE VIEW IF NOT EXISTS cinema.active_batches AS
SELECT pair.1 AS day, pair.2 AS _generation
FROM (SELECT days, generations FROM cinema.commits ORDER BY commit_id DESC LIMIT 1)
ARRAY JOIN arrayZip(days, generations) AS pair;

CREATE VIEW IF NOT EXISTS cinema.minutes AS
SELECT b.* FROM cinema.batch_minutes AS b INNER JOIN cinema.active_batches AS a
ON b.day = a.day AND b._generation = a._generation;
CREATE VIEW IF NOT EXISTS cinema.country_daily AS
SELECT b.* FROM cinema.batch_country AS b INNER JOIN cinema.active_batches AS a
ON b.day = a.day AND b._generation = a._generation;
CREATE VIEW IF NOT EXISTS cinema.top5_daily AS
SELECT b.* FROM cinema.batch_top5 AS b INNER JOIN cinema.active_batches AS a
ON b.day = a.day AND b._generation = a._generation;
CREATE VIEW IF NOT EXISTS cinema.words_daily AS
SELECT b.* FROM cinema.batch_words AS b INNER JOIN cinema.active_batches AS a
ON b.day = a.day AND b._generation = a._generation;

CREATE VIEW IF NOT EXISTS cinema.report AS
WITH (SELECT tuple(boundary, days, generations) FROM cinema.commits
      ORDER BY commit_id DESC LIMIT 1) AS state
SELECT minute, content_id, views, watch_seconds
FROM
(
    SELECT minute, content_id, views, watch_seconds, _generation FROM cinema.batch_minutes
    UNION ALL
    SELECT minute, content_id, views, watch_seconds, '' AS _generation FROM cinema.realtime_minutes
)
WHERE if(_generation = '', minute >= state.1,
    minute < state.1 AND has(state.2, toDate(minute))
    AND _generation = arrayElement(state.3, indexOf(state.2, toDate(minute))));
