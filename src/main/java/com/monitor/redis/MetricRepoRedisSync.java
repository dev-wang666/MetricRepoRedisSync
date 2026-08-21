package com.monitor.redis;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.KeyScanCursor;
import io.lettuce.core.ScanArgs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * metric_repo 变更消费者：轮询 collector.metric_repo，比对快照，刷新 Redis 中受影响 key 的 value。
 *
 * 背景：主 job(job_all_nc.sql) 的 Redis key 已改为稳定英文 metric_key，中文名只保留在 value JSON
 * 的 metric_name_cn 属性里。旧数据靠 on-write 覆盖才更新；本组件实现 on-change：metric_repo 改名时
 * 立即把受影响 key 的 metric_name_cn 改成最新中文名，行被删除 / deleted_at 置位时 DEL 掉对应 key。
 *
 * key 格式：ident|cmp_type|index|{str_|float_|int_}metric_key
 * value 格式：JSON 含 metric_name_cn / metric_value / value_type / collect_ts / ts
 *
 * 只改 metric_name_cn，不动 metric_value/value_type/collect_ts/ts，不重置 TTL。
 */
public class MetricRepoRedisSync {

    private static final Logger LOG = LoggerFactory.getLogger(MetricRepoRedisSync.class);

    // ---- 连接配置(可用 -D 覆盖) ----
    private static final String MYSQL_URL    = System.getProperty("metric.repo.url",    "jdbc:mysql://10.30.60.116:3307/collector");
    private static final String MYSQL_USER   = System.getProperty("metric.repo.user",   "root");
    private static final String MYSQL_PWD    = System.getProperty("metric.repo.password", "GZNT@MySQL2024");
    private static final String REDIS_URL    = System.getProperty("metric.redis.url",   "redis://172.20.253.119:6379/0");
    private static final long   POLL_INTERVAL_SEC = Long.getLong("metric.poll.interval.sec", 5L);

    private static final String[] KEY_PREFIXES = {"str_", "float_", "int_"};
    private static final String NAME_FIELD = "metric_name_cn";
    private static final long SCAN_COUNT = 500L;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** metric_repo 单行快照。deleted 由 deleted_at 是否非空决定。 */
    private static final class RepoRow {
        final String key;
        final String name;
        final String dataType;
        final boolean deleted;

        RepoRow(String key, String name, String dataType, boolean deleted) {
            this.key = key;
            this.name = name;
            this.dataType = dataType;
            this.deleted = deleted;
        }
    }

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    /** 上一轮全量快照；首轮为 null。 */
    private volatile Map<String, RepoRow> snapshot;

    private Connection mySqlConn;
    private RedisClient redisClient;
    private StatefulRedisConnection<String, String> redisConn;
    private RedisCommands<String, String> redis;

    public static void main(String[] args) throws Exception {
        new MetricRepoRedisSync().run();
    }

    void run() throws Exception {
        Class.forName("com.mysql.cj.jdbc.Driver");
        mySqlConn = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PWD);
        redisClient = RedisClient.create(REDIS_URL);
        redisConn = redisClient.connect();
        redis = redisConn.sync();

        Runtime.getRuntime().addShutdownHook(new Thread(this::close));
        LOG.info("MetricRepoRedisSync started. mysql={} redis={} poll={}s",
                MYSQL_URL, REDIS_URL, POLL_INTERVAL_SEC);

        scheduler.scheduleWithFixedDelay(this::pollOnce, 0, POLL_INTERVAL_SEC, TimeUnit.SECONDS);
        Thread.currentThread().join();
    }

    /** 单轮:查表 → 建/比快照 → 刷新 Redis。 */
    void pollOnce() {
        try {
            Map<String, RepoRow> current = queryMetricRepo();
            Map<String, RepoRow> prev = snapshot;
            if (prev == null) {
                LOG.info("first round: snapshot built with {} rows, no action", current.size());
            } else {
                for (Map.Entry<String, RepoRow> e : current.entrySet()) {
                    RepoRow now = e.getValue();
                    RepoRow before = prev.get(e.getKey());
                    if (before == null) {
                        continue; // 新增行：Redis 侧本无此 key 的旧数据，交给遥测流自然写入
                    }
                    if (!now.deleted && !before.deleted && !safeEq(before.name, now.name)) {
                        refreshName(e.getKey(), now.name, before.name);
                    } else if (now.deleted && !before.deleted) {
                        deleteKeys(e.getKey(), "deleted_at set");
                    }
                }
                for (String key : prev.keySet()) {
                    if (!current.containsKey(key)) {
                        deleteKeys(key, "row removed");
                    }
                }
            }
            snapshot = current;
        } catch (Exception e) {
            LOG.error("poll round failed", e);
        }
    }

    private Map<String, RepoRow> queryMetricRepo() throws SQLException {
        Map<String, RepoRow> rows = new HashMap<>();
        String sql = "SELECT `key`, name, deleted_at, data_type FROM metric_repo";
        try (PreparedStatement ps = mySqlConn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                String key = rs.getString("key");
                if (key == null || key.isEmpty()) {
                    continue;
                }
                String name = rs.getString("name");
                boolean deleted = rs.getTimestamp("deleted_at") != null;
                rows.put(key, new RepoRow(key, name == null ? "" : name, rs.getString("data_type"), deleted));
            }
        }
        return rows;
    }

    /** name 变更：把该 metric 下所有受影响 Redis key 的 value 里 metric_name_cn 改成新名。 */
    private void refreshName(String metricKey, String newName, String oldName) {
        List<String> keys = scanKeys(metricKey);
        if (keys.isEmpty()) {
            return;
        }
        int ok = 0;
        for (String rk : keys) {
            try {
                String value = redis.get(rk);
                if (value == null) {
                    continue;
                }
                JsonNode root = MAPPER.readTree(value);
                if (root instanceof ObjectNode obj) {
                    obj.put(NAME_FIELD, newName);
                    String newValue = MAPPER.writeValueAsString(obj);
                    long pttl = redis.pttl(rk); // 正数=剩余毫秒；-1=无过期
                    if (pttl > 0) {
                        redis.psetex(rk, pttl, newValue);
                    } else if (pttl == -1) {
                        redis.set(rk, newValue);
                    } else { // -2 key 已不存在，忽略
                        continue;
                    }
                    ok++;
                } else {
                    LOG.warn("skip non-object value for key {}: {}", rk, value);
                }
            } catch (Exception e) {
                LOG.error("failed to refresh name for key {}", rk, e);
            }
        }
        LOG.info("name changed for metric_key={}: '{}' -> '{}', refreshed {} redis key(s)", metricKey, oldName, newName, ok);
    }

    /** 行被删除 / deleted_at 置位：DEL 该 metric 下所有受影响 Redis key。 */
    private void deleteKeys(String metricKey, String reason) {
        List<String> keys = scanKeys(metricKey);
        if (keys.isEmpty()) {
            return;
        }
        Long removed = redis.del(keys.toArray(new String[0]));
        LOG.info("delete metric_key={} ({}) del {} redis key(s), removed={}", metricKey, reason, keys.size(), removed);
    }

    /** SCAN 定位某 metric_key 下所有相关 Redis key(三个前缀各扫一次)。 */
    private List<String> scanKeys(String metricKey) {
        List<String> found = new ArrayList<>();
        for (String prefix : KEY_PREFIXES) {
            String match = "*|" + prefix + escapeGlob(metricKey);
            String cursor = "0";
            do {
                KeyScanCursor<String> scan = redis.scan(ScanArgs.Builder.limit(SCAN_COUNT).match(match));
                found.addAll(scan.getKeys());
                cursor = scan.getCursor();
            } while (!"0".equals(cursor));
        }
        return found;
    }

    /** redis 模式通配符转义：* ? [ ] 需前缀 \\。 */
    private static String escapeGlob(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '*' || c == '?' || c == '[' || c == ']') {
                sb.append('\\');
            }
            sb.append(c);
        }
        return sb.toString();
    }

    private static boolean safeEq(String a, String b) {
        return a == null ? b == null : a.equals(b);
    }

    private void close() {
        scheduler.shutdownNow();
        if (redisConn != null) {
            try { redisConn.close(); } catch (Exception ignored) { }
        }
        if (redisClient != null) {
            try { redisClient.shutdown(); } catch (Exception ignored) { }
        }
        if (mySqlConn != null) {
            try { mySqlConn.close(); } catch (Exception ignored) { }
        }
        LOG.info("MetricRepoRedisSync stopped");
    }
}
