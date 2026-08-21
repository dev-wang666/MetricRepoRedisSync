# MetricRepoRedisSync 独立进程运行说明

## 1. 组件定位

`MetricRepoRedisSync` 是一个**独立于 Flink 作业的常驻 Java 进程**,用于把 `collector.metric_repo` 中指标的中文名变更、删除操作实时同步到 Redis 存量数据上。

### 为什么需要它

主作业(`job_all_nc.sql`)已经把 Redis key 从中文名改为稳定英文 `metric_key`,中文名只保存在 value JSON 的 `metric_name_cn` 字段里。存量数据的刷新靠 **on-write** 机制:只有该指标继续上报新数据时,中文名才会被覆盖为最新值。改名后不再出数据的指标,会在 TTL(7 天)内一直显示旧中文名。

本组件实现 **on-change** 刷新:轮询 `metric_repo`,发现改名/删除后立即改写或删除受影响 Redis key 的 value,不依赖数据流量。

### 工作方式

```
metric_repo (MySQL 10.30.60.116:3307)
        │  每 5s SELECT 全表(可配)
        ▼
MetricRepoRedisSync ──比对上一轮快照──> 改名 → 改写 metric_name_cn
        │                                   删除 → DEL 受影响 key
        ▼
Redis (172.20.253.119:6379 db0)
```

- **轮询 + 快照 diff**:每轮全量查表与内存快照比对,首轮只建快照不动数据。
- **只改 `metric_name_cn`**:不触碰 `metric_value/value_type/collect_ts/ts`,不重置 TTL。
- 行被硬删除或 `deleted_at` 置位 → DEL 该指标下所有 Redis key。

### Redis key 格式与可选 `index`

Redis key 格式为:

```
ident|cmp_type|index|{str_|float_|int_}metric_key
```

其中 `index`(组件索引)是**可选标签**:主作业 `job_all_nc.sql` 对缺失 `index` 的数据以空串占位,key 形如
`ident|cmp_type||float_xxx`(index 段为空,双竖线)。本组件改名/删除使用的 SCAN 模式
`*|{str_|float_|int_}metric_key` 对「有 index」与「空 index」两种形态都能命中,无需在扫描/删除逻辑上区分。

## 2. 构建

要求:JDK 17、Maven。

```bash
cd E:\Flink\89212
mvn -Psync clean package
```

产物:

| 文件 | 用途 | 大小 |
|------|------|------|
| `target/monitor-sync.jar` | 独立进程,自包含,可 `java -jar` 直接运行 | ~12.8MB |
| `target/monitor-udf.jar` | 主 Flink 作业 jar,不受 sync profile 影响 | ~4.4MB |

`monitor-sync.jar` 内嵌 lettuce + netty + mysql-connector-j + jackson + protobuf + slf4j,Main-Class 已配置为 `com.monitor.redis.MetricRepoRedisSync`,**无任何外部依赖**,生产节点无需 Maven。

## 3. 部署运行

### 3.1 前置条件

运行节点需能访问:

- MySQL `10.30.60.116:3307`(`collector` 库)
- Redis `172.20.253.119:6379`(db0)

对两者只需**读/写本组件所需 key** 的权限。与主作业之间无耦合,主作业无需重启。

### 3.2 直接前台运行(调试)

```bash
java -jar monitor-sync.jar
```

启动正常会输出:

```
[main] INFO MetricRepoRedisSync - MetricRepoRedisSync started. mysql=jdbc:mysql://10.30.60.116:3307/collector redis=redis://172.20.253.119:6379/0 poll=5s
[pool-1-thread-1] INFO MetricRepoRedisSync - first round: snapshot built with 335 rows, no action
```

### 3.3 后台运行(nohup)

```bash
nohup java -jar monitor-sync.jar \
  -Dmetric.repo.url="jdbc:mysql://10.30.60.116:3307/collector" \
  -Dmetric.repo.user=root \
  -Dmetric.repo.password='GZNT@MySQL2024' \
  -Dmetric.redis.url="redis://172.20.253.119:6379/0" \
  -Dmetric.poll.interval.sec=5 \
  > logs/metric-sync.log 2>&1 &
```

> 所有配置都有默认值(见下表),`-D` 仅在需要覆盖时使用。**密码含特殊字符时务必加引号**。

### 3.4 systemd 托管(推荐,生产)

`/etc/systemd/system/metric-sync.service`:

```ini
[Unit]
Description=metric_repo Redis sync consumer
After=network.target

[Service]
ExecStart=/usr/bin/java -jar /opt/monitor-sync/monitor-sync.jar
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

```bash
systemctl daemon-reload
systemctl enable --now metric-sync
systemctl status metric-sync
```

`Restart=always` 保证进程崩溃后自动拉起,无需人工干预。

### 3.5 配置参数

| 系统属性 | 默认值 | 说明 |
|----------|--------|------|
| `metric.repo.url` | `jdbc:mysql://10.30.60.116:3307/collector` | metric_repo 库 JDBC 地址 |
| `metric.repo.user` | `root` | MySQL 用户名 |
| `metric.repo.password` | `GZNT@MySQL2024` | MySQL 密码 |
| `metric.redis.url` | `redis://172.20.253.119:6379/0` | Redis 连接串 |
| `metric.poll.interval.sec` | `5` | 轮询间隔(秒) |

> 生产环境建议把密码从 `-D` 改为环境变量或外部化,避免出现在进程列表/日志中(当前实现仅支持 `-D`,如需可再扩展)。

## 4. 日志与监控

- 启动日志:`MetricRepoRedisSync started. ...` / `first round: snapshot built with N rows, no action`。
- 改名动作:`name changed for metric_key=xxx: '旧名' -> '新名', refreshed N redis key(s)`。
- 删除动作:`delete metric_key=xxx (deleted_at set) del N redis key(s), removed=N`。
- 轮询异常:`poll round failed`(会记录异常堆栈,进程不退出,下轮重试)。

观察示例:

```bash
tail -F logs/metric-sync.log | grep -E "name changed|delete metric_key|poll round failed"
```

## 5. 验证

1. `redis-cli` 记录一条受影响 key 的当前 value(备份):
   ```bash
   redis-cli -h 172.20.253.119 GET 'ident|cmp_type|index|float_xxx'
   ```
2. 在 `metric_repo` 改一条已知 key 的 `name`。
3. 观察日志出现 `name changed ... refreshed N redis key(s)`。
4. 再 `redis-cli GET` 确认 `metric_name_cn` 已更新,且 TTL 未重置:
   ```bash
   redis-cli -h 172.20.253.119 TTL 'ident|cmp_type|index|float_xxx'
   ```
5. 改 `deleted_at` 或删行,确认对应 key 被 DEL,`metric_value/collect_ts/ts` 未被破坏。

## 6. 故障与注意事项

### 6.1 进程崩溃

- **on-write 不受影响**:主作业继续为同一英文 key 写入新数据,新中文名通过维表 join 自然落盘。
- **退化点**:改名后不再出数据的 key 会在 TTL(7 天)内保留旧中文名;删除/硬删除同步停止。
- **重启不自愈**:重启后首轮重建快照只看当前状态,不会补齐崩溃期间漏掉的改名。要消除该窗口,可后续增加"启动全量对账"(启动时 scan 所有 key,凡 `metric_name_cn` 与 `metric_repo` 不一致即刷新)。

### 6.2 并发与一致性

- 改写 Redis value 采用 read-modify-write,**可能与遥测流同时写同一 key**,存在极小概率覆盖丢失。由于两者都只写自身字段且频率低,当前设计可接受;若需严格串行可后续引入 Lua 脚本。
- SCAN 是近似遍历,极端并发下可能漏 key;单实例多进程**不要同时跑两个**本进程,会互相覆盖快照。

### 6.3 边界(当前明确不做)

- 不刷新 `value_type/metric_value`——只由遥测流更新。
- 不改写 TDengine 历史数据——历史数据留 TTL。
- 不处理 `data_type` 变化导致的 key 前缀迁移(str_↔float_↔int_)。
- `enabled` 已由主作业 `job_all_nc.sql` 贯通:禁用指标在 join 视图按「下架」处理、回退英文 `metric_key`(与 `delete_flag` 同源逻辑,见第 1 节配置说明)。本进程**仍不响应 `enabled` 翻转**(不 DEL):禁用是暂态操作,直接删 key 会丢失最新值;若禁用后该指标继续上报,on-write 会用英文名覆盖旧中文名。
- 不感知 `unit/parent_uid` 等其他字段变更。

### 6.4 备份与回滚

上线/变更前用 `redis-cli` 记录受影响 key 的 value 快照,便于比对回滚。
