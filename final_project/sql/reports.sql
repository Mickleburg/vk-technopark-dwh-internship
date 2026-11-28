-- Общий отчёт: закрытые минуты из batch, остальные из realtime.
SELECT * FROM cinema.report ORDER BY minute, content_id;

SELECT boundary AS T, run_id FROM cinema.commits ORDER BY commit_id DESC LIMIT 1;

SELECT day, country, subscription_tier, views, watch_seconds
FROM cinema.country_daily ORDER BY day, country, subscription_tier;

SELECT day, rank, content_id, views FROM cinema.top5_daily ORDER BY day, rank;

SELECT day, word, frequency FROM cinema.words_daily ORDER BY day, frequency DESC, word;

-- Ожидаю ноль строк во всех проверках уникальности.
SELECT minute, content_id, count() FROM cinema.report GROUP BY minute, content_id HAVING count() > 1;
SELECT day, country, subscription_tier, count() FROM cinema.country_daily
GROUP BY day, country, subscription_tier HAVING count() > 1;
SELECT day, rank, count() FROM cinema.top5_daily GROUP BY day, rank HAVING count() > 1;
SELECT day, word, count() FROM cinema.words_daily GROUP BY day, word HAVING count() > 1;

SELECT _dag_id, _run_id, _task_id, _snapshot_id, _data_interval_start, _data_interval_end,
       count(), min(_loaded_at), max(_loaded_at)
FROM cinema.minutes
GROUP BY _dag_id, _run_id, _task_id, _snapshot_id, _data_interval_start, _data_interval_end;
