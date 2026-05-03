-- ============================================================
-- CLICKHOUSE SETUP - DATA2 NETWORK PIPELINE
-- Topics: fg_network_raw_all, fg_network_security, fg_network_auth
-- Important: skips unknown JSON fields from Vector
-- ============================================================

CREATE DATABASE IF NOT EXISTS pfe_db;

-- ============================================================
-- RAW EVENTS
-- ============================================================
DROP TABLE IF EXISTS pfe_db.mv_raw;
DROP TABLE IF EXISTS pfe_db.kafka_raw;
DROP TABLE IF EXISTS pfe_db.t_raw_logs;

CREATE TABLE pfe_db.kafka_raw
(
    event_id String,
    device_id String,
    ts String,
    program String,
    log_type String,
    message String,
    src_ip String,
    dst_ip String,
    mac_address String,
    raw_length UInt32,
    ingested_at String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'fg_network_raw_all',
    kafka_group_name = 'ch_raw_group',
    kafka_format = 'JSONEachRow',
    input_format_skip_unknown_fields = 1;

CREATE TABLE pfe_db.t_raw_logs
(
    event_id String,
    device_id String,
    ts DateTime,
    program String,
    log_type String,
    message String,
    src_ip String,
    dst_ip String,
    mac_address String,
    raw_length UInt32,
    ingested_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (ts, device_id);

CREATE MATERIALIZED VIEW pfe_db.mv_raw
TO pfe_db.t_raw_logs AS
SELECT
    event_id,
    device_id,
    parseDateTimeBestEffort(ts) AS ts,
    program,
    log_type,
    message,
    src_ip,
    dst_ip,
    mac_address,
    raw_length,
    now() AS ingested_at
FROM pfe_db.kafka_raw;

-- ============================================================
-- SECURITY EVENTS
-- ============================================================
DROP TABLE IF EXISTS pfe_db.mv_security;
DROP TABLE IF EXISTS pfe_db.kafka_security;
DROP TABLE IF EXISTS pfe_db.t_security_logs;

CREATE TABLE pfe_db.kafka_security
(
    event_id String,
    device_id String,
    ts String,
    program String,
    log_type String,
    message String,
    src_ip String,
    dst_ip String,
    mac_address String,
    raw_length UInt32,
    ingested_at String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'fg_network_security',
    kafka_group_name = 'ch_security_group',
    kafka_format = 'JSONEachRow',
    input_format_skip_unknown_fields = 1;

CREATE TABLE pfe_db.t_security_logs
(
    event_id String,
    device_id String,
    ts DateTime,
    program String,
    log_type String,
    message String,
    src_ip String,
    dst_ip String,
    mac_address String,
    raw_length UInt32,
    ingested_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (ts, device_id);

CREATE MATERIALIZED VIEW pfe_db.mv_security
TO pfe_db.t_security_logs AS
SELECT
    event_id,
    device_id,
    parseDateTimeBestEffort(ts) AS ts,
    program,
    log_type,
    message,
    src_ip,
    dst_ip,
    mac_address,
    raw_length,
    now() AS ingested_at
FROM pfe_db.kafka_security;

-- ============================================================
-- AUTH EVENTS
-- ============================================================
DROP TABLE IF EXISTS pfe_db.mv_auth;
DROP TABLE IF EXISTS pfe_db.kafka_auth;
DROP TABLE IF EXISTS pfe_db.t_auth_logs;

CREATE TABLE pfe_db.kafka_auth
(
    event_id String,
    device_id String,
    ts String,
    program String,
    log_type String,
    message String,
    src_ip String,
    dst_ip String,
    mac_address String,
    raw_length UInt32,
    ingested_at String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'fg_network_auth',
    kafka_group_name = 'ch_auth_group',
    kafka_format = 'JSONEachRow',
    input_format_skip_unknown_fields = 1;

CREATE TABLE pfe_db.t_auth_logs
(
    event_id String,
    device_id String,
    ts DateTime,
    program String,
    log_type String,
    message String,
    src_ip String,
    dst_ip String,
    mac_address String,
    raw_length UInt32,
    ingested_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (ts, device_id);

CREATE MATERIALIZED VIEW pfe_db.mv_auth
TO pfe_db.t_auth_logs AS
SELECT
    event_id,
    device_id,
    parseDateTimeBestEffort(ts) AS ts,
    program,
    log_type,
    message,
    src_ip,
    dst_ip,
    mac_address,
    raw_length,
    now() AS ingested_at
FROM pfe_db.kafka_auth;

-- ============================================================
-- GLOBAL VIEW
-- ============================================================
DROP VIEW IF EXISTS pfe_db.v_global;

CREATE VIEW pfe_db.v_global AS
SELECT 'raw' AS source, * FROM pfe_db.t_raw_logs
UNION ALL
SELECT 'security' AS source, * FROM pfe_db.t_security_logs
UNION ALL
SELECT 'auth' AS source, * FROM pfe_db.t_auth_logs;