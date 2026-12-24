CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;



CREATE TABLE staging.flights_queue
(
    `airline_id` Nullable(String),
    `fl_date` Nullable(String),
    `op_unique_carrier` Nullable(String),
    `op_carrier_fl_num` Nullable(String),
    `origin_airport_id` Nullable(String),
    `origin` Nullable(String),
    `origin_city_name` Nullable(String),
    `origin_state_abr` Nullable(String),
    `origin_state_fips` Nullable(String),
    `origin_state_nm` Nullable(String),
    `origin_wac` Nullable(String),
    `dest_airport_id` Nullable(String),
    `dest` Nullable(String),
    `dest_city_name` Nullable(String),
    `dest_state_abr` Nullable(String),
    `dest_state_fips` Nullable(String),
    `dest_state_nm` Nullable(String),
    `dest_wac` Nullable(String),
    `crs_dep_time` Nullable(String),
    `dep_time` Nullable(String),
    `dep_delay` Nullable(String),
    `dep_delay_new` Nullable(String),
    `dep_del15` Nullable(String),
    `dep_delay_group` Nullable(String),
    `dep_time_blk` Nullable(String),
    `crs_arr_time` Nullable(String),
    `arr_time` Nullable(String),
    `arr_delay` Nullable(String),
    `arr_del15` Nullable(String),
    `arr_delay_group` Nullable(String),
    `arr_time_blk` Nullable(String),
    `cancelled` Nullable(String),
    `cancellation_code` Nullable(String),
    `diverted` Nullable(String),
    `crs_elapsed_time` Nullable(String),
    `actual_elapsed_time` Nullable(String),
    `air_time` Nullable(String),
    `flights` Nullable(String),
    `distance` Nullable(String),
    `distance_group` Nullable(String),
    `carrier_delay` Nullable(String),
    `weather_delay` Nullable(String),
    `nas_delay` Nullable(String),
    `security_delay` Nullable(String),
    `late_aircraft_delay` Nullable(String),
    `dep_delay_over15` Nullable(String),
    `arr_delay_over15` Nullable(String),
    `total_delay` Nullable(String),
    `any_delay` Nullable(String)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
        kafka_topic_list = 'flights_stream',
	    kafka_group_name = 'clickhouse_flights_group', 
        kafka_format = 'JSONEachRow', 
        kafka_handle_error_mode = 'stream',
        kafka_num_consumers = 3,
        kafka_thread_per_consumer = 1,
        kafka_max_block_size = 10000,
        kafka_flush_interval_ms = 3000;




CREATE TABLE staging.flights_raw
(
    `airline_id` Nullable(String),
    `fl_date` Nullable(String),
    `op_unique_carrier` Nullable(String),
    `op_carrier_fl_num` Nullable(String),
    `origin_airport_id` Nullable(String),
    `origin` Nullable(String),
    `origin_city_name` Nullable(String),
    `origin_state_abr` Nullable(String),
    `origin_state_fips` Nullable(String),
    `origin_state_nm` Nullable(String),
    `origin_wac` Nullable(String),
    `dest_airport_id` Nullable(String),
    `dest` Nullable(String),
    `dest_city_name` Nullable(String),
    `dest_state_abr` Nullable(String),
    `dest_state_fips` Nullable(String),
    `dest_state_nm` Nullable(String),
    `dest_wac` Nullable(String),
    `crs_dep_time` Nullable(String),
    `dep_time` Nullable(String),
    `dep_delay` Nullable(String),
    `dep_delay_new` Nullable(String),
    `dep_del15` Nullable(String),
    `dep_delay_group` Nullable(String),
    `dep_time_blk` Nullable(String),
    `crs_arr_time` Nullable(String),
    `arr_time` Nullable(String),
    `arr_delay` Nullable(String),
    `arr_del15` Nullable(String),
    `arr_delay_group` Nullable(String),
    `arr_time_blk` Nullable(String),
    `cancelled` Nullable(String),
    `cancellation_code` Nullable(String),
    `diverted` Nullable(String),
    `crs_elapsed_time` Nullable(String),
    `actual_elapsed_time` Nullable(String),
    `air_time` Nullable(String),
    `flights` Nullable(String),
    `distance` Nullable(String),
    `distance_group` Nullable(String),
    `carrier_delay` Nullable(String),
    `weather_delay` Nullable(String),
    `nas_delay` Nullable(String),
    `security_delay` Nullable(String),
    `late_aircraft_delay` Nullable(String),
    `dep_delay_over15` Nullable(String),
    `arr_delay_over15` Nullable(String),
    `total_delay` Nullable(String),
    `any_delay` Nullable(String),
    `_message_timestamp` Nullable(DateTime64(3, 'Europe/Moscow')),
    `record_inserted_at` DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    `_topic` LowCardinality(String),
    `_partition` UInt64,
    `_offset` UInt64,
    `_error` Nullable(String),
    `_raw_message` Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + toIntervalDay(30)
SETTINGS index_granularity = 8192;




CREATE MATERIALIZED VIEW staging.mv_flights_kafka TO staging.flights_raw
(
    `airline_id` Nullable(String),
    `fl_date` Nullable(String),
    `op_unique_carrier` Nullable(String),
    `op_carrier_fl_num` Nullable(String),
    `origin_airport_id` Nullable(String),
    `origin` Nullable(String),
    `origin_city_name` Nullable(String),
    `origin_state_abr` Nullable(String),
    `origin_state_fips` Nullable(String),
    `origin_state_nm` Nullable(String),
    `origin_wac` Nullable(String),
    `dest_airport_id` Nullable(String),
    `dest` Nullable(String),
    `dest_city_name` Nullable(String),
    `dest_state_abr` Nullable(String),
    `dest_state_fips` Nullable(String),
    `dest_state_nm` Nullable(String),
    `dest_wac` Nullable(String),
    `crs_dep_time` Nullable(String),
    `dep_time` Nullable(String),
    `dep_delay` Nullable(String),
    `dep_delay_new` Nullable(String),
    `dep_del15` Nullable(String),
    `dep_delay_group` Nullable(String),
    `dep_time_blk` Nullable(String),
    `crs_arr_time` Nullable(String),
    `arr_time` Nullable(String),
    `arr_delay` Nullable(String),
    `arr_del15` Nullable(String),
    `arr_delay_group` Nullable(String),
    `arr_time_blk` Nullable(String),
    `cancelled` Nullable(String),
    `cancellation_code` Nullable(String),
    `diverted` Nullable(String),
    `crs_elapsed_time` Nullable(String),
    `actual_elapsed_time` Nullable(String),
    `air_time` Nullable(String),
    `flights` Nullable(String),
    `distance` Nullable(String),
    `distance_group` Nullable(String),
    `carrier_delay` Nullable(String),
    `weather_delay` Nullable(String),
    `nas_delay` Nullable(String),
    `security_delay` Nullable(String),
    `late_aircraft_delay` Nullable(String),
    `dep_delay_over15` Nullable(String),
    `arr_delay_over15` Nullable(String),
    `total_delay` Nullable(String),
    `any_delay` Nullable(String),
    `_message_timestamp` Nullable(DateTime64(3)),
    `record_inserted_at` DateTime64(3, 'Europe/Moscow'),
    `_topic` LowCardinality(String),
    `_partition` UInt64,
    `_offset` UInt64,
    `_error` Nullable(String),
    `_raw_message` Nullable(String)
)
AS SELECT
    airline_id,
    fl_date,
    op_unique_carrier,
    op_carrier_fl_num,
    origin_airport_id,
    origin,
    origin_city_name,
    origin_state_abr,
    origin_state_fips,
    origin_state_nm,
    origin_wac,
    dest_airport_id,
    dest,
    dest_city_name,
    dest_state_abr,
    dest_state_fips,
    dest_state_nm,
    dest_wac,
    crs_dep_time,
    dep_time,
    dep_delay,
    dep_delay_new,
    dep_del15,
    dep_delay_group,
    dep_time_blk,
    crs_arr_time,
    arr_time,
    arr_delay,
    arr_del15,
    arr_delay_group,
    arr_time_blk,
    cancelled,
    cancellation_code,
    diverted,
    crs_elapsed_time,
    actual_elapsed_time,
    air_time,
    flights,
    distance,
    distance_group,
    carrier_delay,
    weather_delay,
    nas_delay,
    security_delay,
    late_aircraft_delay,
    dep_delay_over15,
    arr_delay_over15,
    total_delay,
    any_delay,
    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    nullIf(_error, '') AS _error,
    nullIf(_raw_message, '') AS _raw_message
FROM staging.flights_queue;



CREATE TABLE staging.flights_errors
(
    `airline_id` Nullable(String),
    `fl_date` Nullable(String),
    `op_unique_carrier` Nullable(String),
    `op_carrier_fl_num` Nullable(String),
    `origin_airport_id` Nullable(String),
    `origin` Nullable(String),
    `origin_city_name` Nullable(String),
    `origin_state_abr` Nullable(String),
    `origin_state_fips` Nullable(String),
    `origin_state_nm` Nullable(String),
    `origin_wac` Nullable(String),
    `dest_airport_id` Nullable(String),
    `dest` Nullable(String),
    `dest_city_name` Nullable(String),
    `dest_state_abr` Nullable(String),
    `dest_state_fips` Nullable(String),
    `dest_state_nm` Nullable(String),
    `dest_wac` Nullable(String),
    `crs_dep_time` Nullable(String),
    `dep_time` Nullable(String),
    `dep_delay` Nullable(String),
    `dep_delay_new` Nullable(String),
    `dep_del15` Nullable(String),
    `dep_delay_group` Nullable(String),
    `dep_time_blk` Nullable(String),
    `crs_arr_time` Nullable(String),
    `arr_time` Nullable(String),
    `arr_delay` Nullable(String),
    `arr_del15` Nullable(String),
    `arr_delay_group` Nullable(String),
    `arr_time_blk` Nullable(String),
    `cancelled` Nullable(String),
    `cancellation_code` Nullable(String),
    `diverted` Nullable(String),
    `crs_elapsed_time` Nullable(String),
    `actual_elapsed_time` Nullable(String),
    `air_time` Nullable(String),
    `flights` Nullable(String),
    `distance` Nullable(String),
    `distance_group` Nullable(String),
    `carrier_delay` Nullable(String),
    `weather_delay` Nullable(String),
    `nas_delay` Nullable(String),
    `security_delay` Nullable(String),
    `late_aircraft_delay` Nullable(String),
    `dep_delay_over15` Nullable(String),
    `arr_delay_over15` Nullable(String),
    `total_delay` Nullable(String),
    `any_delay` Nullable(String),
    `_topic` LowCardinality(String),
    `_partition` UInt64,
    `_offset` UInt64,
    `_error` Nullable(String),
    `_raw_message` Nullable(String),
    `raw_record_inserted_at` DateTime64(3, 'Europe/Moscow'),
    `record_inserted_at` DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    `error_reason` LowCardinality(String),
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1,
    PROJECTION projection_by_error_time
    (
        SELECT
            raw_record_inserted_at,
            record_inserted_at,
            error_reason,
            op_unique_carrier,
            origin,
            dest,
            fl_date
        ORDER BY raw_record_inserted_at, error_reason
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _topic, _partition, _offset)
SETTINGS index_granularity = 8192;


-- Обшие правила

CREATE OR REPLACE VIEW staging.flights_validation_view AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS
    (
        SELECT *
        FROM staging.flights_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    q1.*,
    multiIf(
        _error IS NOT NULL AND _error != '',
        'kafka_json_parse_error',
        parsed_airline_id IS NULL
          OR parsed_fl_date IS NULL
          OR op_unique_carrier IS NULL
          OR origin IS NULL
          OR dest IS NULL
          OR NOT ifNull(n_op_carrier_fl_num BETWEEN 0 AND 4294967295 AND n_op_carrier_fl_num = floor(n_op_carrier_fl_num), 0)
          OR NOT ifNull(n_origin_airport_id BETWEEN 0 AND 4294967295 AND n_origin_airport_id = floor(n_origin_airport_id), 0)
          OR NOT ifNull(n_dest_airport_id BETWEEN 0 AND 4294967295 AND n_dest_airport_id = floor(n_dest_airport_id), 0)
          OR NOT ifNull(n_crs_dep_time BETWEEN 0 AND 65535 AND n_crs_dep_time = floor(n_crs_dep_time), 0)
          OR NOT ifNull(n_crs_arr_time BETWEEN 0 AND 65535 AND n_crs_arr_time = floor(n_crs_arr_time), 0)
          OR NOT ifNull(n_distance BETWEEN 0 AND 65535 AND n_distance = floor(n_distance), 0)
          OR NOT ifNull(n_cancelled BETWEEN 0 AND 255 AND n_cancelled = floor(n_cancelled), 0)
          OR NOT ifNull(n_diverted BETWEEN 0 AND 255 AND n_diverted = floor(n_diverted), 0)
          OR NOT ifNull(n_flights BETWEEN 0 AND 255 AND n_flights = floor(n_flights), 0)
          OR NOT ifNull(n_distance_group BETWEEN 0 AND 255 AND n_distance_group = floor(n_distance_group), 0)
          OR NOT ifNull(n_dep_delay_over15 BETWEEN 0 AND 255 AND n_dep_delay_over15 = floor(n_dep_delay_over15), 0)
          OR NOT ifNull(n_arr_delay_over15 BETWEEN 0 AND 255 AND n_arr_delay_over15 = floor(n_arr_delay_over15), 0)
          OR NOT ifNull(n_any_delay BETWEEN 0 AND 255 AND n_any_delay = floor(n_any_delay), 0),
            'required_type_error',
        n_dep_delay IS NOT NULL AND n_dep_delay_over15 != (n_dep_delay >= 15),
            'inconsistent_dep_delay_over15',
        n_arr_delay IS NOT NULL AND n_arr_delay_over15 != (n_arr_delay >= 15),
            'inconsistent_arr_delay_over15',
        n_any_delay != greatest(n_dep_delay_over15, n_arr_delay_over15),
            'inconsistent_any_delay',
        ''
    ) AS validation_error_reason
FROM
(
    SELECT
        *,
        toUInt64OrNull(airline_id) AS parsed_airline_id,
        toDateOrNull(fl_date) AS parsed_fl_date,
        nullIf(trimBoth(cancellation_code), '') AS normalized_cancel_code,
        toFloat64OrNull(op_carrier_fl_num) AS n_op_carrier_fl_num,
        toFloat64OrNull(origin_airport_id) AS n_origin_airport_id,
        toFloat64OrNull(dest_airport_id) AS n_dest_airport_id,
        toFloat64OrNull(cancelled) AS n_cancelled,
        toFloat64OrNull(diverted) AS n_diverted,
        toFloat64OrNull(flights) AS n_flights,
        toFloat64OrNull(distance) AS n_distance,
        toFloat64OrNull(distance_group) AS n_distance_group,
        toFloat64OrNull(dep_delay_over15) AS n_dep_delay_over15,
        toFloat64OrNull(arr_delay_over15) AS n_arr_delay_over15,
        toFloat64OrNull(any_delay) AS n_any_delay,
        toFloat64OrNull(crs_elapsed_time) AS n_crs_elapsed_time,
        toFloat64OrNull(origin_state_fips) AS n_origin_state_fips,
        toFloat64OrNull(dest_state_fips) AS n_dest_state_fips,
        toFloat64OrNull(origin_wac) AS n_origin_wac,
        toFloat64OrNull(dest_wac) AS n_dest_wac,
        toFloat64OrNull(dep_delay) AS n_dep_delay,
        toFloat64OrNull(arr_delay) AS n_arr_delay,
        toFloat64OrNull(dep_delay_new) AS n_dep_delay_new,
        toFloat64OrNull(dep_del15) AS n_dep_del15,
        toFloat64OrNull(arr_del15) AS n_arr_del15,
        toFloat64OrNull(dep_delay_group) AS n_dep_delay_group,
        toFloat64OrNull(arr_delay_group) AS n_arr_delay_group,
        toFloat64OrNull(actual_elapsed_time) AS n_actual_elapsed_time,
        toFloat64OrNull(air_time) AS n_air_time,
        toFloat64OrNull(carrier_delay) AS n_carrier_delay,
        toFloat64OrNull(weather_delay) AS n_weather_delay,
        toFloat64OrNull(nas_delay) AS n_nas_delay,
        toFloat64OrNull(security_delay) AS n_security_delay,
        toFloat64OrNull(late_aircraft_delay) AS n_late_aircraft_delay,
        toFloat64OrNull(total_delay) AS n_total_delay,
        toFloat64OrNull(crs_dep_time) AS n_crs_dep_time,
        toFloat64OrNull(crs_arr_time) AS n_crs_arr_time,
        toFloat64OrNull(dep_time) AS n_dep_time,
        toFloat64OrNull(arr_time) AS n_arr_time
    FROM q0
) AS q1;


CREATE OR REPLACE VIEW staging.flights_valid_view
(
    `airline_id` UInt64,
    `fl_date` Date,
    `op_unique_carrier` LowCardinality(String),
    `op_carrier_fl_num` UInt32,
    `origin_airport_id` UInt32,
    `origin` LowCardinality(String),
    `origin_city_name` LowCardinality(Nullable(String)),
    `origin_state_abr` LowCardinality(Nullable(String)),
    `origin_state_fips` Nullable(UInt8),
    `origin_state_nm` LowCardinality(Nullable(String)),
    `origin_wac` Nullable(UInt16),
    `dest_airport_id` UInt32,
    `dest` LowCardinality(String),
    `dest_city_name` LowCardinality(Nullable(String)),
    `dest_state_abr` LowCardinality(Nullable(String)),
    `dest_state_fips` Nullable(UInt8),
    `dest_state_nm` LowCardinality(Nullable(String)),
    `dest_wac` Nullable(UInt16),
    `crs_dep_time` UInt16,
    `dep_time` Nullable(UInt16),
    `dep_delay` Nullable(Int32),
    `dep_delay_new` Nullable(Int32),
    `dep_del15` Nullable(UInt8),
    `dep_delay_group` Nullable(Int8),
    `dep_time_blk` LowCardinality(Nullable(String)),
    `crs_arr_time` UInt16,
    `arr_time` Nullable(UInt16),
    `arr_delay` Nullable(Int32),
    `arr_del15` Nullable(UInt8),
    `arr_delay_group` Nullable(Int8),
    `arr_time_blk` LowCardinality(Nullable(String)),
    `cancelled` UInt8,
    `cancellation_code` Nullable(Enum8('A' = 1, 'B' = 2, 'C' = 3, 'D' = 4)),
    `diverted` UInt8,
    `crs_elapsed_time` Nullable(Int32),
    `actual_elapsed_time` Nullable(Int32),
    `air_time` Nullable(Int32),
    `flights` UInt8,
    `distance` UInt16,
    `distance_group` UInt8,
    `carrier_delay` Nullable(Int32),
    `weather_delay` Nullable(Int32),
    `nas_delay` Nullable(Int32),
    `security_delay` Nullable(Int32),
    `late_aircraft_delay` Nullable(Int32),
    `dep_delay_over15` UInt8,
    `arr_delay_over15` UInt8,
    `total_delay` Nullable(Int32),
    `any_delay` UInt8,
    `raw_record_inserted_at` DateTime64(3, 'Europe/Moscow')
)
AS WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS
    (
        SELECT *
        FROM staging.flights_validation_view(record_inserted_at = inserted_start, record_inserted_at = inserted_end)
    )
SELECT
    assumeNotNull(q0.parsed_airline_id) AS airline_id,
    assumeNotNull(q0.parsed_fl_date) AS fl_date,
    assumeNotNull(q0.op_unique_carrier) AS op_unique_carrier,
    assumeNotNull(toUInt32(q0.n_op_carrier_fl_num)) AS op_carrier_fl_num,
    assumeNotNull(toUInt32(q0.n_origin_airport_id)) AS origin_airport_id,
    assumeNotNull(q0.origin) AS origin,
    q0.origin_city_name,
    q0.origin_state_abr,
    toUInt8(q0.n_origin_state_fips) AS origin_state_fips,
    q0.origin_state_nm,
    toUInt16(q0.n_origin_wac) AS origin_wac,
    assumeNotNull(toUInt32(q0.n_dest_airport_id)) AS dest_airport_id,
    assumeNotNull(q0.dest) AS dest,
    q0.dest_city_name,
    q0.dest_state_abr,
    toUInt8(q0.n_dest_state_fips) AS dest_state_fips,
    q0.dest_state_nm,
    toUInt16(q0.n_dest_wac) AS dest_wac,
    assumeNotNull(toUInt16(q0.n_crs_dep_time)) AS crs_dep_time,
    toUInt16(q0.n_dep_time) AS dep_time,
    toInt32(q0.n_dep_delay) AS dep_delay,
    toInt32(q0.n_dep_delay_new) AS dep_delay_new,
    toUInt8(q0.n_dep_del15) AS dep_del15,
    toInt8(q0.n_dep_delay_group) AS dep_delay_group,
    q0.dep_time_blk,
    assumeNotNull(toUInt16(q0.n_crs_arr_time)) AS crs_arr_time,
    toUInt16(q0.n_arr_time) AS arr_time,
    toInt32(q0.n_arr_delay) AS arr_delay,
    toUInt8(q0.n_arr_del15) AS arr_del15,
    toInt8(q0.n_arr_delay_group) AS arr_delay_group,
    q0.arr_time_blk,
    assumeNotNull(toUInt8(q0.n_cancelled)) AS cancelled,
    CAST(if(ifNull(q0.normalized_cancel_code IN ('A', 'B', 'C', 'D'), 0), q0.normalized_cancel_code, NULL) AS Nullable(Enum8('A' = 1, 'B' = 2, 'C' = 3, 'D' = 4))) AS cancellation_code,
    assumeNotNull(toUInt8(q0.n_diverted)) AS diverted,
    toInt32(q0.n_crs_elapsed_time) AS crs_elapsed_time,
    toInt32(q0.n_actual_elapsed_time) AS actual_elapsed_time,
    toInt32(q0.n_air_time) AS air_time,
    assumeNotNull(toUInt8(q0.n_flights)) AS flights,
    assumeNotNull(toUInt16(q0.n_distance)) AS distance,
    assumeNotNull(toUInt8(q0.n_distance_group)) AS distance_group,
    toInt32(q0.n_carrier_delay) AS carrier_delay,
    toInt32(q0.n_weather_delay) AS weather_delay,
    toInt32(q0.n_nas_delay) AS nas_delay,
    toInt32(q0.n_security_delay) AS security_delay,
    toInt32(q0.n_late_aircraft_delay) AS late_aircraft_delay,
    assumeNotNull(toUInt8(q0.n_dep_delay_over15)) AS dep_delay_over15,
    assumeNotNull(toUInt8(q0.n_arr_delay_over15)) AS arr_delay_over15,
    toInt32(q0.n_total_delay) AS total_delay,
    assumeNotNull(toUInt8(q0.n_any_delay)) AS any_delay,
    q0.record_inserted_at AS raw_record_inserted_at
FROM q0
WHERE q0.validation_error_reason = '';


CREATE OR REPLACE VIEW staging.flights_errors_view
(
    `airline_id` Nullable(String),
    `fl_date` Nullable(String),
    `op_unique_carrier` Nullable(String),
    `op_carrier_fl_num` Nullable(String),
    `origin_airport_id` Nullable(String),
    `origin` Nullable(String),
    `origin_city_name` Nullable(String),
    `origin_state_abr` Nullable(String),
    `origin_state_fips` Nullable(String),
    `origin_state_nm` Nullable(String),
    `origin_wac` Nullable(String),
    `dest_airport_id` Nullable(String),
    `dest` Nullable(String),
    `dest_city_name` Nullable(String),
    `dest_state_abr` Nullable(String),
    `dest_state_fips` Nullable(String),
    `dest_state_nm` Nullable(String),
    `dest_wac` Nullable(String),
    `crs_dep_time` Nullable(String),
    `dep_time` Nullable(String),
    `dep_delay` Nullable(String),
    `dep_delay_new` Nullable(String),
    `dep_del15` Nullable(String),
    `dep_delay_group` Nullable(String),
    `dep_time_blk` Nullable(String),
    `crs_arr_time` Nullable(String),
    `arr_time` Nullable(String),
    `arr_delay` Nullable(String),
    `arr_del15` Nullable(String),
    `arr_delay_group` Nullable(String),
    `arr_time_blk` Nullable(String),
    `cancelled` Nullable(String),
    `cancellation_code` Nullable(String),
    `diverted` Nullable(String),
    `crs_elapsed_time` Nullable(String),
    `actual_elapsed_time` Nullable(String),
    `air_time` Nullable(String),
    `flights` Nullable(String),
    `distance` Nullable(String),
    `distance_group` Nullable(String),
    `carrier_delay` Nullable(String),
    `weather_delay` Nullable(String),
    `nas_delay` Nullable(String),
    `security_delay` Nullable(String),
    `late_aircraft_delay` Nullable(String),
    `dep_delay_over15` Nullable(String),
    `arr_delay_over15` Nullable(String),
    `total_delay` Nullable(String),
    `any_delay` Nullable(String),
    `_topic` LowCardinality(String),
    `_partition` UInt64,
    `_offset` UInt64,
    `_error` Nullable(String),
    `_raw_message` Nullable(String),
    `raw_record_inserted_at` DateTime64(3, 'Europe/Moscow'),
    `error_reason` String
)
AS WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS
    (
        SELECT *
        FROM staging.flights_validation_view(record_inserted_at = inserted_start, record_inserted_at = inserted_end)
    )
SELECT
    q0.airline_id,
    q0.fl_date,
    q0.op_unique_carrier,
    q0.op_carrier_fl_num,
    q0.origin_airport_id,
    q0.origin,
    q0.origin_city_name,
    q0.origin_state_abr,
    q0.origin_state_fips,
    q0.origin_state_nm,
    q0.origin_wac,
    q0.dest_airport_id,
    q0.dest,
    q0.dest_city_name,
    q0.dest_state_abr,
    q0.dest_state_fips,
    q0.dest_state_nm,
    q0.dest_wac,
    q0.crs_dep_time,
    q0.dep_time,
    q0.dep_delay,
    q0.dep_delay_new,
    q0.dep_del15,
    q0.dep_delay_group,
    q0.dep_time_blk,
    q0.crs_arr_time,
    q0.arr_time,
    q0.arr_delay,
    q0.arr_del15,
    q0.arr_delay_group,
    q0.arr_time_blk,
    q0.cancelled,
    q0.cancellation_code,
    q0.diverted,
    q0.crs_elapsed_time,
    q0.actual_elapsed_time,
    q0.air_time,
    q0.flights,
    q0.distance,
    q0.distance_group,
    q0.carrier_delay,
    q0.weather_delay,
    q0.nas_delay,
    q0.security_delay,
    q0.late_aircraft_delay,
    q0.dep_delay_over15,
    q0.arr_delay_over15,
    q0.total_delay,
    q0.any_delay,
    q0._topic,
    q0._partition,
    q0._offset,
    q0._error,
    q0._raw_message,
    q0.record_inserted_at AS raw_record_inserted_at,
    q0.validation_error_reason AS error_reason
FROM q0
WHERE q0.validation_error_reason != '';



CREATE TABLE storage.flights_clean
(
    `airline_id` UInt64,
    `fl_date` Date,
    `op_unique_carrier` LowCardinality(String),
    `op_carrier_fl_num` UInt32,
    `origin_airport_id` UInt32,
    `origin` LowCardinality(String),
    `origin_city_name` LowCardinality(Nullable(String)),
    `origin_state_abr` LowCardinality(Nullable(String)),
    `origin_state_fips` Nullable(UInt8),
    `origin_state_nm` LowCardinality(Nullable(String)),
    `origin_wac` Nullable(UInt16),
    `dest_airport_id` UInt32,
    `dest` LowCardinality(String),
    `dest_city_name` LowCardinality(Nullable(String)),
    `dest_state_abr` LowCardinality(Nullable(String)),
    `dest_state_fips` Nullable(UInt8),
    `dest_state_nm` LowCardinality(Nullable(String)),
    `dest_wac` Nullable(UInt16),
    `crs_dep_time` UInt16,
    `dep_time` Nullable(UInt16),
    `dep_delay` Nullable(Int32),
    `dep_delay_new` Nullable(Int32),
    `dep_del15` Nullable(UInt8),
    `dep_delay_group` Nullable(Int8),
    `dep_time_blk` LowCardinality(Nullable(String)),
    `crs_arr_time` UInt16,
    `arr_time` Nullable(UInt16),
    `arr_delay` Nullable(Int32),
    `arr_del15` Nullable(UInt8),
    `arr_delay_group` Nullable(Int8),
    `arr_time_blk` LowCardinality(Nullable(String)),
    `cancelled` UInt8,
    `cancellation_code` Nullable(Enum8('A' = 1, 'B' = 2, 'C' = 3, 'D' = 4)),
    `diverted` UInt8,
    `crs_elapsed_time` Nullable(Int32),
    `actual_elapsed_time` Nullable(Int32),
    `air_time` Nullable(Int32),
    `flights` UInt8,
    `distance` UInt16,
    `distance_group` UInt8,
    `carrier_delay` Nullable(Int32),
    `weather_delay` Nullable(Int32),
    `nas_delay` Nullable(Int32),
    `security_delay` Nullable(Int32),
    `late_aircraft_delay` Nullable(Int32),
    `dep_delay_over15` UInt8,
    `arr_delay_over15` UInt8,
    `total_delay` Nullable(Int32),
    `any_delay` UInt8,
    `raw_record_inserted_at` DateTime64(3, 'Europe/Moscow'),
    `record_inserted_at` DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_raw_record_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 4,
    INDEX idx_distance distance TYPE minmax GRANULARITY 1,
    INDEX idx_dest dest TYPE bloom_filter(0.01) GRANULARITY 4,
    PROJECTION projection_by_route
    (
        select origin, dest, fl_date, op_unique_carrier, dep_delay, arr_delay, cancelled
        ORDER by origin, dest, fl_date
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(fl_date)
ORDER BY (fl_date, op_unique_carrier, origin, airline_id)
SETTINGS index_granularity = 8192;



CREATE TABLE data_marts.flights_daily_mart
(
    `fl_date` Date,
    `op_unique_carrier` LowCardinality(String),
    `origin` LowCardinality(String),
    `flights_cnt` AggregateFunction(count),
    `cancelled_sum` AggregateFunction(sum, UInt8),
    `diverted_sum` AggregateFunction(sum, UInt8),
    `dep_delayed15_sum` AggregateFunction(sum, UInt8),
    `arr_delayed15_sum` AggregateFunction(sum, UInt8),
    `distance_sum` AggregateFunction(sum, UInt16),
    `dep_delay_avg` AggregateFunction(avg, Nullable(Int32)),
    `dep_delay_max` AggregateFunction(max, Nullable(Int32)),
    `arr_delay_avg` AggregateFunction(avg, Nullable(Int32)),
    `arr_delay_min` AggregateFunction(min, Nullable(Int32)),
    `arr_delay_max` AggregateFunction(max, Nullable(Int32)),
    `arr_delay_p95` AggregateFunction(quantileTDigest(0.95), Nullable(Int32)),
    `carrier_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `weather_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `nas_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `security_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `late_aircraft_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `total_delay_sum` AggregateFunction(sum, Nullable(Int32))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYear(fl_date)
ORDER BY (fl_date, op_unique_carrier, origin)
SETTINGS index_granularity = 8192;



CREATE MATERIALIZED VIEW data_marts.mv_flights_daily_mart TO data_marts.flights_daily_mart
(
    `fl_date` Date,
    `op_unique_carrier` LowCardinality(String),
    `origin` LowCardinality(String),
    `flights_cnt` AggregateFunction(count),
    `cancelled_sum` AggregateFunction(sum, UInt8),
    `diverted_sum` AggregateFunction(sum, UInt8),
    `dep_delayed15_sum` AggregateFunction(sum, UInt8),
    `arr_delayed15_sum` AggregateFunction(sum, UInt8),
    `distance_sum` AggregateFunction(sum, UInt16),
    `dep_delay_avg` AggregateFunction(avg, Nullable(Int32)),
    `dep_delay_max` AggregateFunction(max, Nullable(Int32)),
    `arr_delay_avg` AggregateFunction(avg, Nullable(Int32)),
    `arr_delay_min` AggregateFunction(min, Nullable(Int32)),
    `arr_delay_max` AggregateFunction(max, Nullable(Int32)),
    `arr_delay_p95` AggregateFunction(quantileTDigest(0.95), Nullable(Int32)),
    `carrier_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `weather_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `nas_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `security_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `late_aircraft_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `total_delay_sum` AggregateFunction(sum, Nullable(Int32))
)
AS SELECT
    fl_date,
    op_unique_carrier,
    origin,
    countState() AS flights_cnt,
    sumState(cancelled) AS cancelled_sum,
    sumState(diverted) AS diverted_sum,
    sumState(dep_delay_over15) AS dep_delayed15_sum,
    sumState(arr_delay_over15) AS arr_delayed15_sum,
    sumState(distance) AS distance_sum,
    avgState(dep_delay) AS dep_delay_avg,
    maxState(dep_delay) AS dep_delay_max,
    avgState(arr_delay) AS arr_delay_avg,
    minState(arr_delay) AS arr_delay_min,
    maxState(arr_delay) AS arr_delay_max,
    quantileTDigestState(0.95)(arr_delay) AS arr_delay_p95,
    sumState(carrier_delay) AS carrier_delay_sum,
    sumState(weather_delay) AS weather_delay_sum,
    sumState(nas_delay) AS nas_delay_sum,
    sumState(security_delay) AS security_delay_sum,
    sumState(late_aircraft_delay) AS late_aircraft_delay_sum,
    sumState(total_delay) AS total_delay_sum
FROM storage.flights_clean
GROUP by fl_date, op_unique_carrier, origin;



CREATE VIEW data_marts.flights_daily_view
(
    `fl_date` Date,
    `op_unique_carrier` LowCardinality(String),
    `origin` LowCardinality(String),
    `flights_count` UInt64,
    `cancelled_total` UInt64,
    `diverted_total` UInt64,
    `dep_delayed15_total` UInt64,
    `arr_delayed15_total` UInt64,
    `distance_total` UInt64,
    `avg_dep_delay` Nullable(Float64),
    `max_dep_delay` Nullable(Int32),
    `avg_arr_delay` Nullable(Float64),
    `min_arr_delay` Nullable(Int32),
    `max_arr_delay` Nullable(Int32),
    `arr_delay_95_percentile` Nullable(Float32),
    `carrier_delay_total` Nullable(Int64),
    `weather_delay_total` Nullable(Int64),
    `nas_delay_total` Nullable(Int64),
    `security_delay_total` Nullable(Int64),
    `late_aircraft_delay_total` Nullable(Int64),
    `total_delay_total` Nullable(Int64)
)
AS SELECT
    fl_date,
    op_unique_carrier,
    origin,
    countMerge(flights_cnt) AS flights_count,
    sumMerge(cancelled_sum) AS cancelled_total,
    sumMerge(diverted_sum) AS diverted_total,
    sumMerge(dep_delayed15_sum) AS dep_delayed15_total,
    sumMerge(arr_delayed15_sum) AS arr_delayed15_total,
    sumMerge(distance_sum) AS distance_total,
    avgMerge(dep_delay_avg) AS avg_dep_delay,
    maxMerge(dep_delay_max) AS max_dep_delay,
    avgMerge(arr_delay_avg) AS avg_arr_delay,
    minMerge(arr_delay_min) AS min_arr_delay,
    maxMerge(arr_delay_max) AS max_arr_delay,
    quantileTDigestMerge(0.95)(arr_delay_p95) AS arr_delay_95_percentile,
    sumMerge(carrier_delay_sum) AS carrier_delay_total,
    sumMerge(weather_delay_sum) AS weather_delay_total,
    sumMerge(nas_delay_sum) AS nas_delay_total,
    sumMerge(security_delay_sum) AS security_delay_total,
    sumMerge(late_aircraft_delay_sum) AS late_aircraft_delay_total,
    sumMerge(total_delay_sum) AS total_delay_total
FROM data_marts.flights_daily_mart
GROUP by fl_date, op_unique_carrier, origin;



CREATE TABLE data_marts.flights_yearly_mart
(
    `flight_year` UInt16,
    `op_unique_carrier` LowCardinality(String),
    `flights_cnt` AggregateFunction(count),
    `cancelled_sum` AggregateFunction(sum, UInt8),
    `diverted_sum` AggregateFunction(sum, UInt8),
    `dep_delayed15_sum` AggregateFunction(sum, UInt8),
    `arr_delayed15_sum` AggregateFunction(sum, UInt8),
    `distance_sum` AggregateFunction(sum, UInt16),
    `dep_delay_avg` AggregateFunction(avg, Nullable(Int32)),
    `dep_delay_max` AggregateFunction(max, Nullable(Int32)),
    `arr_delay_avg` AggregateFunction(avg, Nullable(Int32)),
    `arr_delay_min` AggregateFunction(min, Nullable(Int32)),
    `arr_delay_max` AggregateFunction(max, Nullable(Int32)),
    `arr_delay_p95` AggregateFunction(quantileTDigest(0.95), Nullable(Int32)),
    `carrier_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `weather_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `nas_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `security_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `late_aircraft_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `total_delay_sum` AggregateFunction(sum, Nullable(Int32))
)
ENGINE = AggregatingMergeTree
PARTITION BY flight_year
ORDER BY (flight_year, op_unique_carrier)
SETTINGS index_granularity = 8192;



CREATE MATERIALIZED VIEW data_marts.mv_flights_yearly_mart TO data_marts.flights_yearly_mart
(
    `flight_year` UInt16,
    `op_unique_carrier` LowCardinality(String),
    `flights_cnt` AggregateFunction(count),
    `cancelled_sum` AggregateFunction(sum, UInt8),
    `diverted_sum` AggregateFunction(sum, UInt8),
    `dep_delayed15_sum` AggregateFunction(sum, UInt8),
    `arr_delayed15_sum` AggregateFunction(sum, UInt8),
    `distance_sum` AggregateFunction(sum, UInt16),
    `dep_delay_avg` AggregateFunction(avg, Nullable(Int32)),
    `dep_delay_max` AggregateFunction(max, Nullable(Int32)),
    `arr_delay_avg` AggregateFunction(avg, Nullable(Int32)),
    `arr_delay_min` AggregateFunction(min, Nullable(Int32)),
    `arr_delay_max` AggregateFunction(max, Nullable(Int32)),
    `arr_delay_p95` AggregateFunction(quantileTDigest(0.95), Nullable(Int32)),
    `carrier_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `weather_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `nas_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `security_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `late_aircraft_delay_sum` AggregateFunction(sum, Nullable(Int32)),
    `total_delay_sum` AggregateFunction(sum, Nullable(Int32))
)
AS SELECT
    toYear(fl_date) AS flight_year,
    op_unique_carrier,
    countState() AS flights_cnt,
    sumState(cancelled) AS cancelled_sum,
    sumState(diverted) AS diverted_sum,
    sumState(dep_delay_over15) AS dep_delayed15_sum,
    sumState(arr_delay_over15) AS arr_delayed15_sum,
    sumState(distance) AS distance_sum,
    avgState(dep_delay) AS dep_delay_avg,
    maxState(dep_delay) AS dep_delay_max,
    avgState(arr_delay) AS arr_delay_avg,
    minState(arr_delay) AS arr_delay_min,
    maxState(arr_delay) AS arr_delay_max,
    quantileTDigestState(0.95)(arr_delay) AS arr_delay_p95,
    sumState(carrier_delay) AS carrier_delay_sum,
    sumState(weather_delay) AS weather_delay_sum,
    sumState(nas_delay) AS nas_delay_sum,
    sumState(security_delay) AS security_delay_sum,
    sumState(late_aircraft_delay) AS late_aircraft_delay_sum,
    sumState(total_delay) AS total_delay_sum
FROM storage.flights_clean
GROUP by flight_year, op_unique_carrier;



CREATE VIEW data_marts.flights_yearly_view
(
    `flight_year` UInt16,
    `op_unique_carrier` LowCardinality(String),
    `flights_count` UInt64,
    `cancelled_total` UInt64,
    `diverted_total` UInt64,
    `dep_delayed15_total` UInt64,
    `arr_delayed15_total` UInt64,
    `distance_total` UInt64,
    `avg_dep_delay` Nullable(Float64),
    `max_dep_delay` Nullable(Int32),
    `avg_arr_delay` Nullable(Float64),
    `min_arr_delay` Nullable(Int32),
    `max_arr_delay` Nullable(Int32),
    `arr_delay_95_percentile` Nullable(Float32),
    `carrier_delay_total` Nullable(Int64),
    `weather_delay_total` Nullable(Int64),
    `nas_delay_total` Nullable(Int64),
    `security_delay_total` Nullable(Int64),
    `late_aircraft_delay_total` Nullable(Int64),
    `total_delay_total` Nullable(Int64)
)
AS SELECT
    flight_year,
    op_unique_carrier,
    countMerge(flights_cnt) AS flights_count,
    sumMerge(cancelled_sum) AS cancelled_total,
    sumMerge(diverted_sum) AS diverted_total,
    sumMerge(dep_delayed15_sum) AS dep_delayed15_total,
    sumMerge(arr_delayed15_sum) AS arr_delayed15_total,
    sumMerge(distance_sum) AS distance_total,
    avgMerge(dep_delay_avg) AS avg_dep_delay,
    maxMerge(dep_delay_max) AS max_dep_delay,
    avgMerge(arr_delay_avg) AS avg_arr_delay,
    minMerge(arr_delay_min) AS min_arr_delay,
    maxMerge(arr_delay_max) AS max_arr_delay,
    quantileTDigestMerge(0.95)(arr_delay_p95) AS arr_delay_95_percentile,
    sumMerge(carrier_delay_sum) AS carrier_delay_total,
    sumMerge(weather_delay_sum) AS weather_delay_total,
    sumMerge(nas_delay_sum) AS nas_delay_total,
    sumMerge(security_delay_sum) AS security_delay_total,
    sumMerge(late_aircraft_delay_sum) AS late_aircraft_delay_total,
    sumMerge(total_delay_sum) AS total_delay_total
FROM data_marts.flights_yearly_mart
GROUP by flight_year, op_unique_carrier;


