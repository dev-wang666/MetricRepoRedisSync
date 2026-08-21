-- 注意：ext_tags 是 TAG（每子表存一份），受 TDengine「全部 tag 值总长 ≤ 16KB、NCHAR 每字符 4 字节」约束，
-- 列宽取 NCHAR(2048)，与固定标签（合计 NCHAR(1024)）最坏情况合计约 12.3KB，仍在预算内。
-- 其写入值上限由 UDF ExtractExtTagsUdf 的 EXT_TAGS_BUDGET=2000 兜底（合法 JSON、不截断单值）；
-- 调整列宽时须保证 NCHAR(宽) ≥ EXT_TAGS_BUDGET，且扩展后 tag 值总长仍在 16KB 内。
CREATE DATABASE IF NOT EXISTS monitor KEEP 365 DURATION 10;
USE monitor;
CREATE STABLE IF NOT EXISTS device_metric_numeric_detail ( ts TIMESTAMP, metric_key NCHAR(256), metric_value DOUBLE, collect_ts BIGINT ) TAGS ( ident NCHAR(128), source NCHAR(128), cmp_type NCHAR(64), `index` NCHAR(64), cmp_ident NCHAR(128), host NCHAR(128), target_name NCHAR(128), region NCHAR(64), dc NCHAR(64), device_type NCHAR(64), ip NCHAR(64), ext_tags NCHAR(2048) );
CREATE STABLE IF NOT EXISTS device_metric_character_detail ( ts TIMESTAMP, metric_key NCHAR(256), metric_value NCHAR(1024), collect_ts BIGINT ) TAGS ( ident NCHAR(128), source NCHAR(128), cmp_type NCHAR(64), `index` NCHAR(64), cmp_ident NCHAR(128), host NCHAR(128), target_name NCHAR(128), region NCHAR(64), dc NCHAR(64), device_type NCHAR(64), ip NCHAR(64), ext_tags NCHAR(2048) );
CREATE STABLE IF NOT EXISTS device_metric_trend_1min ( ts TIMESTAMP, metric_key NCHAR(256), win_end TIMESTAMP, min_val DOUBLE, max_val DOUBLE, avg_val DOUBLE, cnt BIGINT ) TAGS ( ident NCHAR(128), source NCHAR(128), cmp_type NCHAR(64), `index` NCHAR(64), cmp_ident NCHAR(128), host NCHAR(128), target_name NCHAR(128), region NCHAR(64), dc NCHAR(64), device_type NCHAR(64), ip NCHAR(64), ext_tags NCHAR(2048) );
CREATE STABLE IF NOT EXISTS device_metric_trend_1h ( ts TIMESTAMP, metric_key NCHAR(256), win_end TIMESTAMP, min_val DOUBLE, max_val DOUBLE, avg_val DOUBLE, cnt BIGINT ) TAGS ( ident NCHAR(128), source NCHAR(128), cmp_type NCHAR(64), `index` NCHAR(64), cmp_ident NCHAR(128), host NCHAR(128), target_name NCHAR(128), region NCHAR(64), dc NCHAR(64), device_type NCHAR(64), ip NCHAR(64), ext_tags NCHAR(2048) );
