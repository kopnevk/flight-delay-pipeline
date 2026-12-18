SELECT error_reason, count() AS rows_count,
       countIf(notEmpty(ifNull(_error, ''))) AS parser_errors,
       countIf(notEmpty(ifNull(_raw_message, ''))) AS saved_payloads
FROM staging.flights_errors
GROUP BY error_reason
ORDER BY rows_count DESC;

-- Баланс данных
SELECT *,
       if(n_raw = 0 AND n_clean = 0 AND n_errors = 0 AND n_daily = 0 AND n_yearly = 0,
          'EMPTY', if(raw_diff = 0 AND daily_diff = 0 AND yearly_diff = 0, 'OK', 'ERROR')) AS status
FROM
(
    SELECT
        (SELECT count() FROM staging.flights_raw) AS n_raw,
        (SELECT count() FROM storage.flights_clean) AS n_clean,
        (SELECT count() FROM staging.flights_errors) AS n_errors,
        (SELECT sum(flights_count) FROM data_marts.flights_daily_view) AS n_daily,
        (SELECT sum(flights_count) FROM data_marts.flights_yearly_view) AS n_yearly,
        toInt64(n_raw) - toInt64(n_clean) - toInt64(n_errors) AS raw_diff,
        toInt64(n_clean) - toInt64(n_daily) AS daily_diff,
        toInt64(n_clean) - toInt64(n_yearly) AS yearly_diff
);


-- Сырые данные
SELECT queryID() AS query_id, parsed_fl_date AS fl_date_key, op_unique_carrier,
       count() AS flights_count, sum(toUInt8(n_cancelled)) AS cancelled_total,
       avg(toInt32(n_arr_delay)) AS avg_arr_delay, max(toInt32(n_arr_delay)) AS max_arr_delay,
       quantileTDigest(0.95)(toInt32(n_arr_delay)) AS arr_delay_95_percentile
FROM staging.flights_validation_view
WHERE validation_error_reason = '' AND origin = 'JFK'
GROUP BY fl_date_key, op_unique_carrier
ORDER BY fl_date_key, op_unique_carrier
SETTINGS use_query_cache = 0,
		 use_query_condition_cache = 0,
         optimize_use_projections = 0,
         use_skip_indexes = 0,
         log_comment = 'flights_jfk_raw';
-- f25200ec-41a8-4b72-8040-0e234f5c7d5e
-- 623cab8d-f05f-45c2-940c-7932ebba8f2c

-- Storage без проекции
SELECT queryID() AS query_id, fl_date, op_unique_carrier,
       count() AS flights_count, sum(cancelled) AS cancelled_total,
       avg(arr_delay) AS avg_arr_delay, max(arr_delay) AS max_arr_delay,
       quantileTDigest(0.95)(arr_delay) AS arr_delay_95_percentile
FROM storage.flights_clean
WHERE origin = 'JFK'
GROUP BY fl_date, op_unique_carrier
ORDER BY fl_date, op_unique_carrier
SETTINGS use_query_cache = 0,
		 use_query_condition_cache = 0,
         optimize_use_projections = 0,
         use_skip_indexes = 0,
         log_comment = 'flights_jfk_off';
-- c4a06e56-35b8-4ed8-b755-9d6ea7a52410
-- 36c4a9d3-8e30-43ca-976c-d1b7d647351d

-- Storage с разрешённой проекцией
SELECT queryID() AS query_id, fl_date, op_unique_carrier,
       count() AS flights_count, sum(cancelled) AS cancelled_total,
       avg(arr_delay) AS avg_arr_delay, max(arr_delay) AS max_arr_delay,
       quantileTDigest(0.95)(arr_delay) AS arr_delay_95_percentile
FROM storage.flights_clean
WHERE origin = 'JFK'
GROUP BY fl_date, op_unique_carrier
ORDER BY fl_date, op_unique_carrier
SETTINGS use_query_cache = 0,
		 use_query_condition_cache = 0,
         optimize_use_projections = 1,
         use_skip_indexes = 1,
         log_comment = 'flights_jfk_on';
-- 235d23d9-ac72-43b2-b69c-85896ed79892
-- 94d5384b-6292-4a7d-9752-c21db5fe1f8b

-- Дневная витрина
SELECT queryID() AS query_id, fl_date, op_unique_carrier,
       flights_count, cancelled_total, avg_arr_delay, max_arr_delay, arr_delay_95_percentile
FROM data_marts.flights_daily_view
WHERE origin = 'JFK'
ORDER BY fl_date, op_unique_carrier
SETTINGS use_query_cache = 0,
		 use_query_condition_cache = 0,
         optimize_use_projections = 0,
         use_skip_indexes = 0,
         log_comment = 'flights_jfk_mart';
-- aa928b5d-a61f-4380-ac68-cfc90f5c1dec
-- de9acf8c-e0d7-46b5-a926-5e644208d515


EXPLAIN indexes = 1, projections = 1
SELECT queryID() AS query_id, fl_date, op_unique_carrier,
       count() AS flights_count, sum(cancelled) AS cancelled_total,
       avg(arr_delay) AS avg_arr_delay, max(arr_delay) AS max_arr_delay,
       quantileTDigest(0.95)(arr_delay) AS arr_delay_95_percentile
FROM storage.flights_clean
WHERE origin = 'JFK'
GROUP BY fl_date, op_unique_carrier
ORDER BY fl_date, op_unique_carrier
SETTINGS use_query_cache = 0,
		 use_query_condition_cache = 0,
         use_skip_indexes_on_data_read = 0,
		 optimize_use_projections = 1,
		 use_skip_indexes = 1;


-- Сравнение производительности запросов
WITH target_queries AS
(
    SELECT * FROM VALUES(
        'label String, id String',
        ('Сырые данные', '623cab8d-f05f-45c2-940c-7932ebba8f2c'),
        ('Без оптимизаций', '36c4a9d3-8e30-43ca-976c-d1b7d647351d'),
        ('С оптимизациями', '94d5384b-6292-4a7d-9752-c21db5fe1f8b'),
        ('Дневная витрина', 'de9acf8c-e0d7-46b5-a926-5e644208d515')
    )
)
SELECT
    t.label,
    q.query_duration_ms,
    q.read_rows,
    formatReadableSize(q.read_bytes) AS read_size,
    formatReadableSize(q.memory_usage) AS memory_used
FROM system.query_log AS q
INNER JOIN target_queries AS t ON q.query_id = t.id
WHERE q.type = 'QueryFinish'
    AND q.is_initial_query = 1
ORDER BY q.query_duration_ms DESC;


SELECT
    (SELECT count() FROM staging.flights_raw) AS raw_count,
    (SELECT count() FROM storage.flights_clean) AS clean_count,
    (SELECT count() FROM staging.flights_errors) AS errors_count;


SELECT toYear(fl_date) AS yr, 'clean' AS src,
       count() AS flights_count, sum(cancelled) AS cancelled_total
FROM storage.flights_clean
GROUP BY yr
UNION ALL
SELECT toYear(fl_date) AS yr, 'daily' AS src,
       countMerge(flights_cnt), sumMerge(cancelled_sum)
FROM data_marts.flights_daily_mart
GROUP BY yr
UNION ALL
SELECT flight_year AS yr, 'yearly' AS src,
       countMerge(flights_cnt), sumMerge(cancelled_sum)
FROM data_marts.flights_yearly_mart
GROUP BY yr
ORDER BY yr, src;
