-- 设备指标实时入库：Kafka 遥测 -> 维表Join -> Redis 最新值 / TDengine 明细+趋势 / 脏数据
SET 'table.exec.sink.upsert-materialize' = 'NONE';
SET 'pipeline.operator-chaining.enabled' = 'true';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '30s';
SET 'execution.checkpointing.min-pause' = '10s';
SET 'execution.checkpointing.tolerable-failed-checkpoints' = '5';
SET 'table.exec.state.ttl' = '2592000s';
SET 'table.exec.mini-batch.enabled' = 'false';

-- ============ 重启策略 + 告警策略 ============
-- 重启：failure-rate（过密失败则放弃重启转 FAILED，由告警兜底）
SET 'restart-strategy' = 'failure-rate';
SET 'restart-strategy.failure-rate.max-failures-per-interval' = '5';
SET 'restart-strategy.failure-rate.failure-rate-interval' = '5min';
SET 'restart-strategy.failure-rate.delay' = '10s';
-- 备选 fixed-delay（固定次数重试，有硬上限），需用时替换上面 4 行：
-- SET 'restart-strategy' = 'fixed-delay';
-- SET 'restart-strategy.fixed-delay.attempts' = '5';
-- SET 'restart-strategy.fixed-delay.delay' = '10s';

-- 告警：Prometheus 导出指标 + 外部 Alertmanager/Grafana 规则
-- 注意：standalone/session 提交时 reporter 走集群 flink-conf.yaml，本 SET 不生效
SET 'metrics.reporter.prom.factory.class' = 'org.apache.flink.metrics.prometheus.PrometheusReporterFactory';
SET 'metrics.reporter.prom.port' = '9249';
-- 规则示例（指标名以实际导出名为准）：重启>3/h、checkpoint 连续失败、作业 FAILED -> P0/P1；
--                                checkpoint 超时、watermark 停滞、脏数据突增 -> P2

-- UDF/UDTF：ExplodeFields 拆 fields，ExtractExtTags 提取扩展标签
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS ExplodeFields   AS 'com.monitor.udtf.ExplodeFieldsUdtf' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS ExtractExtTags AS 'com.monitor.udf.ExtractExtTagsUdf'    LANGUAGE JAVA;

-- ============ 维表：Paimon 指标字典 ============
CREATE CATALOG IF NOT EXISTS paimon_catalog WITH (
    'type' = 'paimon',
    'warehouse' = 'file:///home/user/paimon'
);

CREATE DATABASE IF NOT EXISTS paimon_catalog.`default`;

-- 重建维表时取消注释：
-- DROP TABLE IF EXISTS paimon_catalog.`default`.metric_repo_dim;

-- 指标维表（CDC 从 metric_repo 同步，按 metric_key 去重）
CREATE TABLE IF NOT EXISTS paimon_catalog.`default`.metric_repo_dim (
    metric_key     STRING,
    metric_name_cn STRING,
    delete_flag    INT,
    enabled        BOOLEAN,
    data_type      STRING,
    PRIMARY KEY (metric_key) NOT ENFORCED
) WITH (
    'merge-engine' = 'deduplicate'
);

-- 遥测源表（Kafka）
CREATE TABLE device_metrics_source (
    name        STRING,
    fields      STRING,
    tags        MAP<STRING, STRING>,
    `timestamp` BIGINT,
    ts          AS TO_TIMESTAMP_LTZ(`timestamp`, 0),
    proc_time   AS PROCTIME(),
    WATERMARK FOR ts AS ts - INTERVAL '2' SECOND,
    kafka_topic      STRING METADATA FROM 'topic'      VIRTUAL,
    kafka_partition  INT    METADATA FROM 'partition'  VIRTUAL,
    kafka_offset     BIGINT METADATA FROM 'offset'     VIRTUAL,
    kafka_ts_ingest  TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = 'nt_telegraf_kafka',
    'properties.bootstrap.servers' = '10.30.60.115:9094',
    'properties.group.id' = 'flink-device-metrics-job',
    'scan.startup.mode' = 'latest-offset',
    'properties.auto.offset.reset' = 'latest',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true',
    'properties.fetch.min.bytes' = '8192',
    'properties.fetch.max.wait.ms' = '100',
    'properties.max.partition.fetch.bytes' = '10485760',
    'properties.fetch.max.bytes' = '52428800'
);

-- 指标库 CDC 源（MySQL metric_repo）
CREATE TABLE metric_repo_cdc_source (
    `id`         BIGINT,
    `key`        STRING,
    `name`       STRING,
    `deleted_at` TIMESTAMP(3),
    -- tinyint(1) 在 flink-cdc 中默认映射为 BOOLEAN（存 0/1），故声明 BOOLEAN
    `enabled`    BOOLEAN,
    `data_type`  STRING,
    PRIMARY KEY (`id`) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = '10.30.60.116',
    'port' = '3307',
    'username' = 'root',
    'password' = 'GZNT@MySQL2024',
    'database-name' = 'collector',
    'table-name' = 'metric_repo',
    'scan.startup.mode' = 'initial',
    'scan.incremental.snapshot.enabled' = 'true',
    'scan.incremental.snapshot.chunk.size' = '8096',
    'connect.timeout' = '30s',
    'connect.max-retries' = '3',
    'server-id' = '5400-5404',
    -- 不能跳过 DELETE：硬删除须流入维表，否则已删指标带旧名复活
    'debezium.include.schema.changes' = 'false'
);

CREATE TEMPORARY VIEW cdc_filter_view AS
SELECT
    `key`        AS metric_key,
    `name`       AS metric_name_cn,
    CASE WHEN deleted_at IS NULL THEN 0 ELSE 1 END AS delete_flag,
    `enabled`    AS enabled,
    `data_type`  AS data_type
FROM metric_repo_cdc_source
WHERE `key` IS NOT NULL;

-- Redis 最新值
CREATE TABLE redis_latest_metrics (
    redis_key    STRING,
    redis_value  STRING,
    PRIMARY KEY (redis_key) NOT ENFORCED
) WITH (
    'connector' = 'redis',
    'redis-mode' = 'single',
    'host' = '172.20.253.119',
    'port' = '6379',
    'database' = '0',
    'command' = 'SET',
    'value.data.structure' = 'column',
    'ttl' = '604800'
);

-- 脏数据 Topic
CREATE TABLE kafka_dirty_data (
    raw_name        STRING,
    raw_fields      STRING,
    raw_tags        STRING,
    raw_collect_ts  BIGINT,
    error_type      STRING,
    kafka_topic     STRING,
    kafka_partition INT,
    kafka_offset    BIGINT,
    ingest_ts       TIMESTAMP_LTZ(3),
    dt              STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'flink_dirty_data',
    'properties.bootstrap.servers' = '172.20.253.119:9092',
    'format' = 'json'
);

-- TDengine 数值明细表
CREATE TABLE td_numeric_detail (
    ts            TIMESTAMP_LTZ(3),
    metric_key    STRING,
    metric_value  DOUBLE,
    collect_ts    BIGINT,
    tbname        STRING,
    ident         STRING,
    source        STRING,
    cmp_type      STRING,
    `index`       STRING,
    cmp_ident     STRING,
    host          STRING,
    target_name   STRING,
    region        STRING,
    dc            STRING,
    device_type   STRING,
    ip            STRING,
    ext_tags      STRING
) WITH (
    'connector' = 'tdengine-connector',
    'td.jdbc.mode' = 'sink',
    'td.jdbc.url' = 'jdbc:TAOS://172.20.253.119:6030/monitor?user=root&password=taosdata',
    'sink.db.name' = 'monitor',
    'sink.supertable.name' = 'device_metric_numeric_detail',
    'sink.batch.size' = '200'
);

-- TDengine 字符明细表
CREATE TABLE td_character_detail (
    ts            TIMESTAMP_LTZ(3),
    metric_key    STRING,
    metric_value  STRING,
    collect_ts    BIGINT,
    tbname        STRING,
    ident         STRING,
    source        STRING,
    cmp_type      STRING,
    `index`       STRING,
    cmp_ident     STRING,
    host          STRING,
    target_name   STRING,
    region        STRING,
    dc            STRING,
    device_type   STRING,
    ip            STRING,
    ext_tags      STRING
) WITH (
    'connector' = 'tdengine-connector',
    'td.jdbc.mode' = 'sink',
    'td.jdbc.url' = 'jdbc:TAOS://172.20.253.119:6030/monitor?user=root&password=taosdata',
    'sink.db.name' = 'monitor',
    'sink.supertable.name' = 'device_metric_character_detail',
    'sink.batch.size' = '200'
);

-- TDengine 1min 趋势表
CREATE TABLE td_trend_1min (
    ts            TIMESTAMP_LTZ(3),
    metric_key    STRING,
    win_end       TIMESTAMP_LTZ(3),
    min_val       DOUBLE,
    max_val       DOUBLE,
    avg_val       DOUBLE,
    cnt           BIGINT,
    tbname        STRING,
    ident         STRING,
    source        STRING,
    cmp_type      STRING,
    `index`       STRING,
    cmp_ident     STRING,
    host          STRING,
    target_name   STRING,
    region        STRING,
    dc            STRING,
    device_type   STRING,
    ip            STRING,
    ext_tags      STRING
) WITH (
    'connector' = 'tdengine-connector',
    'td.jdbc.mode' = 'sink',
    'td.jdbc.url' = 'jdbc:TAOS://172.20.253.119:6030/monitor?user=root&password=taosdata',
    'sink.db.name' = 'monitor',
    'sink.supertable.name' = 'device_metric_trend_1min',
    'sink.batch.size' = '100'
);

-- TDengine 1h 趋势表
CREATE TABLE td_trend_1h (
    ts            TIMESTAMP_LTZ(3),
    metric_key    STRING,
    win_end       TIMESTAMP_LTZ(3),
    min_val       DOUBLE,
    max_val       DOUBLE,
    avg_val       DOUBLE,
    cnt           BIGINT,
    tbname        STRING,
    ident         STRING,
    source        STRING,
    cmp_type      STRING,
    `index`       STRING,
    cmp_ident     STRING,
    host          STRING,
    target_name   STRING,
    region        STRING,
    dc            STRING,
    device_type   STRING,
    ip            STRING,
    ext_tags      STRING
) WITH (
    'connector' = 'tdengine-connector',
    'td.jdbc.mode' = 'sink',
    'td.jdbc.url' = 'jdbc:TAOS://172.20.253.119:6030/monitor?user=root&password=taosdata',
    'sink.db.name' = 'monitor',
    'sink.supertable.name' = 'device_metric_trend_1h',
    'sink.batch.size' = '100'
);

-- 解析视图：UDF 把 name+fields 拆成单指标行
CREATE TEMPORARY VIEW parsed_metrics AS
SELECT
    s.name,
    s.fields,
    s.tags,
    s.`timestamp`,
    s.tags['ident']                          AS ident,
    t.metric_key,
    t.metric_value,
    t.is_numeric,
    t.drop_reason,
    s.tags['source']                         AS source,
    s.tags['cmp_type']                       AS cmp_type,
    COALESCE(s.tags['index'], '')           AS `index`,
    s.tags['cmp_ident']                      AS cmp_ident,
    s.tags['host']                           AS host,
    s.tags['target_name']                    AS target_name,
    s.tags['region']                         AS region,
    s.tags['dc']                             AS dc,
    s.tags['device_type']                    AS device_type,
    s.tags['ip']                             AS ip,
    ExtractExtTags(s.tags)                   AS ext_tags,
    s.ts,
    s.proc_time,
    s.kafka_topic,
    s.kafka_partition,
    s.kafka_offset,
    s.kafka_ts_ingest
FROM device_metrics_source s,
    LATERAL TABLE(ExplodeFields(s.name, s.fields)) AS t(metric_key, metric_value, is_numeric, drop_reason);

-- 清洗视图：过滤缺核心字段/解析失败的记录
CREATE TEMPORARY VIEW clean_metrics AS
SELECT
    ident,
    metric_key,
    metric_value,
    is_numeric,
    source,
    cmp_type,
    `index`,
    cmp_ident,
    host,
    target_name,
    region,
    dc,
    device_type,
    ip,
    ext_tags,
    `timestamp` AS collect_ts,
    ts,
    proc_time
FROM parsed_metrics
WHERE name IS NOT NULL AND name <> ''
  AND ident IS NOT NULL AND ident <> ''
  AND fields IS NOT NULL AND fields <> ''
  AND `timestamp` IS NOT NULL AND `timestamp` > 0
  AND cmp_type IS NOT NULL AND cmp_type <> ''
  AND tags IS NOT NULL
  AND drop_reason IS NULL;

-- 关联视图：维表补中文名；enabled=0/delete_flag=1 回退英文 key（COALESCE 兼容维表历史 NULL）
CREATE TEMPORARY VIEW metric_join_view AS
SELECT
    m.*,
    CASE WHEN dim.metric_key IS NOT NULL AND dim.delete_flag = 0
              AND COALESCE(dim.enabled, TRUE)
         THEN dim.metric_name_cn ELSE m.metric_key END AS metric_name_cn,
    dim.data_type AS data_type
FROM clean_metrics m
LEFT JOIN paimon_catalog.`default`.metric_repo_dim FOR SYSTEM_TIME AS OF m.proc_time AS dim
    ON m.metric_key = dim.metric_key;

EXECUTE STATEMENT SET
BEGIN
    -- 1) 指标字典 -> Paimon 维表
    INSERT INTO paimon_catalog.`default`.metric_repo_dim
    SELECT
        metric_key,
        metric_name_cn,
        delete_flag,
        enabled,
        data_type
    FROM cdc_filter_view;

    -- 2) 最新值 -> Redis
    INSERT INTO redis_latest_metrics
    SELECT
        CONCAT_WS('|',
            ident,
            cmp_type,
            `index`,
            CONCAT(
                CASE
                    WHEN data_type = 'string'                 THEN 'str_'
                    WHEN data_type = 'float'                  THEN 'float_'
                    WHEN data_type = 'int'                    THEN 'int_'
                    WHEN NOT is_numeric                       THEN 'str_'
                    WHEN LOCATE('.', metric_value) > 0
                      OR LOCATE('e', metric_value) > 0
                      OR LOCATE('E', metric_value) > 0        THEN 'float_'
                    ELSE                                          'int_'
                END,
                metric_key
            )
        ) AS redis_key,
        JSON_OBJECT(
            KEY 'metric_name_cn' VALUE metric_name_cn,
            KEY 'metric_value' VALUE metric_value,
            KEY 'value_type' VALUE CASE
                WHEN data_type = 'string'                 THEN 'STRING'
                WHEN data_type = 'float'                  THEN 'FLOAT'
                WHEN data_type = 'int'                    THEN 'INT'
                WHEN NOT is_numeric                       THEN 'STRING'
                WHEN LOCATE('.', metric_value) > 0
                  OR LOCATE('e', metric_value) > 0
                  OR LOCATE('E', metric_value) > 0        THEN 'FLOAT'
                ELSE                                          'INT'
            END,
            KEY 'collect_ts' VALUE CAST(collect_ts AS STRING),
            KEY 'ts' VALUE CAST(ts AS STRING)
        ) AS redis_value
    FROM metric_join_view;

    -- 3) 结构非法记录 -> 脏数据
    INSERT INTO kafka_dirty_data
    SELECT
        name AS raw_name,
        fields AS raw_fields,
        JSON_STRING(tags) AS raw_tags,
        `timestamp` AS raw_collect_ts,
        CASE
            WHEN tags IS NULL THEN 'TAGS_EMPTY'
            WHEN tags['ident'] IS NULL OR tags['ident'] = '' THEN 'IDENT_EMPTY'
            WHEN name IS NULL OR name = '' THEN 'NAME_EMPTY'
            WHEN fields IS NULL OR fields = '' THEN 'FIELDS_EMPTY'
            WHEN `timestamp` IS NULL OR `timestamp` <= 0 THEN 'TS_INVALID'
            WHEN tags['cmp_type'] IS NULL OR tags['cmp_type'] = '' THEN 'CMP_TYPE_EMPTY'
            ELSE 'UNKNOWN'
        END AS error_type,
        kafka_topic,
        kafka_partition,
        kafka_offset,
        kafka_ts_ingest AS ingest_ts,
        DATE_FORMAT(kafka_ts_ingest, 'yyyy-MM-dd') AS dt
    FROM device_metrics_source
    WHERE tags['ident'] IS NULL OR tags['ident'] = ''
       OR name IS NULL OR name = ''
       OR fields IS NULL OR fields = ''
       OR `timestamp` IS NULL OR `timestamp` <= 0
       OR tags['cmp_type'] IS NULL OR tags['cmp_type'] = ''
       OR tags IS NULL;

    -- 4) 解析失败指标 -> 脏数据
    INSERT INTO kafka_dirty_data
    SELECT
        name AS raw_name,
        fields AS raw_fields,
        JSON_STRING(tags) AS raw_tags,
        `timestamp` AS raw_collect_ts,
        CASE drop_reason
            WHEN 'INVALID_FIELDS_JSON' THEN 'METRIC_INVALID_FIELDS_JSON'
            WHEN 'FIELDS_NOT_OBJECT'   THEN 'METRIC_FIELDS_NOT_OBJECT'
            WHEN 'NULL_VALUE'          THEN 'METRIC_NULL_VALUE'
            WHEN 'UNSUPPORTED_VALUE'   THEN 'METRIC_UNSUPPORTED_VALUE'
            ELSE 'METRIC_UNKNOWN'
        END AS error_type,
        kafka_topic,
        kafka_partition,
        kafka_offset,
        kafka_ts_ingest AS ingest_ts,
        DATE_FORMAT(kafka_ts_ingest, 'yyyy-MM-dd') AS dt
    FROM parsed_metrics
    WHERE drop_reason IS NOT NULL
      AND name IS NOT NULL AND name <> ''
      AND ident IS NOT NULL AND ident <> ''
      AND fields IS NOT NULL AND fields <> ''
      AND `timestamp` IS NOT NULL AND `timestamp` > 0
      AND cmp_type IS NOT NULL AND cmp_type <> ''
      AND tags IS NOT NULL;

    -- tbname 子表粒度=设备+组件(ident|cmp_type|index)，metric_key 仅作列过滤，避免子表爆炸；四条 INSERT 规则一致
    -- 5) 数值明细 -> TDengine
    INSERT INTO td_numeric_detail
    SELECT
        ts,
        REPLACE(REPLACE(metric_key, '\', '_'), '''', '_') AS metric_key,
        CAST(metric_value AS DOUBLE) AS metric_value,
        collect_ts,
        REPLACE(REPLACE(CONCAT('dn_', SUBSTR(REGEXP_REPLACE(ident, '[^0-9a-zA-Z_]', '_'), 1, 24), '_', MD5(CONCAT(ident, '|', COALESCE(cmp_type, ''), '|', COALESCE(`index`, '')))), '\', '_'), '''', '_') AS tbname,
        REPLACE(REPLACE(ident, '\', '_'), '''', '_') AS ident,
        REPLACE(REPLACE(source, '\', '_'), '''', '_') AS source,
        REPLACE(REPLACE(cmp_type, '\', '_'), '''', '_') AS cmp_type,
        REPLACE(REPLACE(`index`, '\', '_'), '''', '_') AS `index`,
        REPLACE(REPLACE(cmp_ident, '\', '_'), '''', '_') AS cmp_ident,
        REPLACE(REPLACE(host, '\', '_'), '''', '_') AS host,
        REPLACE(REPLACE(target_name, '\', '_'), '''', '_') AS target_name,
        REPLACE(REPLACE(region, '\', '_'), '''', '_') AS region,
        REPLACE(REPLACE(dc, '\', '_'), '''', '_') AS dc,
        REPLACE(REPLACE(device_type, '\', '_'), '''', '_') AS device_type,
        REPLACE(REPLACE(ip, '\', '_'), '''', '_') AS ip,
        REPLACE(REPLACE(COALESCE(ext_tags, '{}'), '\', '_'), '''', '_') AS ext_tags
    FROM metric_join_view
    WHERE is_numeric = true
      AND (data_type IN ('float', 'int') OR data_type IS NULL);

    -- 6) 字符明细 -> TDengine
    INSERT INTO td_character_detail
    SELECT
        ts,
        REPLACE(REPLACE(metric_key, '\', '_'), '''', '_') AS metric_key,
        REPLACE(REPLACE(metric_value, '\', '_'), '''', '_') AS metric_value,
        collect_ts,
        REPLACE(REPLACE(CONCAT('ds_', SUBSTR(REGEXP_REPLACE(ident, '[^0-9a-zA-Z_]', '_'), 1, 24), '_', MD5(CONCAT(ident, '|', COALESCE(cmp_type, ''), '|', COALESCE(`index`, '')))), '\', '_'), '''', '_') AS tbname,
        REPLACE(REPLACE(ident, '\', '_'), '''', '_') AS ident,
        REPLACE(REPLACE(source, '\', '_'), '''', '_') AS source,
        REPLACE(REPLACE(cmp_type, '\', '_'), '''', '_') AS cmp_type,
        REPLACE(REPLACE(`index`, '\', '_'), '''', '_') AS `index`,
        REPLACE(REPLACE(cmp_ident, '\', '_'), '''', '_') AS cmp_ident,
        REPLACE(REPLACE(host, '\', '_'), '''', '_') AS host,
        REPLACE(REPLACE(target_name, '\', '_'), '''', '_') AS target_name,
        REPLACE(REPLACE(region, '\', '_'), '''', '_') AS region,
        REPLACE(REPLACE(dc, '\', '_'), '''', '_') AS dc,
        REPLACE(REPLACE(device_type, '\', '_'), '''', '_') AS device_type,
        REPLACE(REPLACE(ip, '\', '_'), '''', '_') AS ip,
        REPLACE(REPLACE(COALESCE(ext_tags, '{}'), '\', '_'), '''', '_') AS ext_tags
    FROM metric_join_view
    WHERE data_type = 'string' OR is_numeric = false;

    -- 7) 1min 趋势 -> TDengine
    INSERT INTO td_trend_1min
    SELECT
        window_start AS ts,
        REPLACE(REPLACE(metric_key, '\', '_'), '''', '_') AS metric_key,
        window_end AS win_end,
        MIN(CAST(metric_value AS DOUBLE)) AS min_val,
        MAX(CAST(metric_value AS DOUBLE)) AS max_val,
        AVG(CAST(metric_value AS DOUBLE)) AS avg_val,
        COUNT(*) AS cnt,
        REPLACE(REPLACE(CONCAT('t1m_', SUBSTR(REGEXP_REPLACE(ident, '[^0-9a-zA-Z_]', '_'), 1, 24), '_', MD5(CONCAT(ident, '|', COALESCE(cmp_type, ''), '|', COALESCE(`index`, '')))), '\', '_'), '''', '_') AS tbname,
        REPLACE(REPLACE(ident, '\', '_'), '''', '_') AS ident,
        REPLACE(REPLACE(MAX(source), '\', '_'), '''', '_') AS source,
        REPLACE(REPLACE(MAX(cmp_type), '\', '_'), '''', '_') AS cmp_type,
        REPLACE(REPLACE(MAX(`index`), '\', '_'), '''', '_') AS `index`,
        REPLACE(REPLACE(MAX(cmp_ident), '\', '_'), '''', '_') AS cmp_ident,
        REPLACE(REPLACE(MAX(host), '\', '_'), '''', '_') AS host,
        REPLACE(REPLACE(MAX(target_name), '\', '_'), '''', '_') AS target_name,
        REPLACE(REPLACE(MAX(region), '\', '_'), '''', '_') AS region,
        REPLACE(REPLACE(MAX(dc), '\', '_'), '''', '_') AS dc,
        REPLACE(REPLACE(MAX(device_type), '\', '_'), '''', '_') AS device_type,
        REPLACE(REPLACE(MAX(ip), '\', '_'), '''', '_') AS ip,
        REPLACE(REPLACE(COALESCE(MAX(ext_tags), '{}'), '\', '_'), '''', '_') AS ext_tags
    FROM TABLE(
        TUMBLE(TABLE metric_join_view, DESCRIPTOR(ts), INTERVAL '1' MINUTE)
    )
    WHERE is_numeric = true
      AND (data_type IN ('float', 'int') OR data_type IS NULL)
    GROUP BY
        ident,
        cmp_type,
        `index`,
        metric_key,
        window_start,
        window_end;

    -- 8) 1h 趋势 -> TDengine
    INSERT INTO td_trend_1h
    SELECT
        window_start AS ts,
        REPLACE(REPLACE(metric_key, '\', '_'), '''', '_') AS metric_key,
        window_end AS win_end,
        MIN(CAST(metric_value AS DOUBLE)) AS min_val,
        MAX(CAST(metric_value AS DOUBLE)) AS max_val,
        AVG(CAST(metric_value AS DOUBLE)) AS avg_val,
        COUNT(*) AS cnt,
        REPLACE(REPLACE(CONCAT('t1h_', SUBSTR(REGEXP_REPLACE(ident, '[^0-9a-zA-Z_]', '_'), 1, 24), '_', MD5(CONCAT(ident, '|', COALESCE(cmp_type, ''), '|', COALESCE(`index`, '')))), '\', '_'), '''', '_') AS tbname,
        REPLACE(REPLACE(ident, '\', '_'), '''', '_') AS ident,
        REPLACE(REPLACE(MAX(source), '\', '_'), '''', '_') AS source,
        REPLACE(REPLACE(MAX(cmp_type), '\', '_'), '''', '_') AS cmp_type,
        REPLACE(REPLACE(MAX(`index`), '\', '_'), '''', '_') AS `index`,
        REPLACE(REPLACE(MAX(cmp_ident), '\', '_'), '''', '_') AS cmp_ident,
        REPLACE(REPLACE(MAX(host), '\', '_'), '''', '_') AS host,
        REPLACE(REPLACE(MAX(target_name), '\', '_'), '''', '_') AS target_name,
        REPLACE(REPLACE(MAX(region), '\', '_'), '''', '_') AS region,
        REPLACE(REPLACE(MAX(dc), '\', '_'), '''', '_') AS dc,
        REPLACE(REPLACE(MAX(device_type), '\', '_'), '''', '_') AS device_type,
        REPLACE(REPLACE(MAX(ip), '\', '_'), '''', '_') AS ip,
        REPLACE(REPLACE(COALESCE(MAX(ext_tags), '{}'), '\', '_'), '''', '_') AS ext_tags
    FROM TABLE(
        TUMBLE(TABLE metric_join_view, DESCRIPTOR(ts), INTERVAL '1' HOUR)
    )
    WHERE is_numeric = true
      AND (data_type IN ('float', 'int') OR data_type IS NULL)
    GROUP BY
        ident,
        cmp_type,
        `index`,
        metric_key,
        window_start,
        window_end;
END;
