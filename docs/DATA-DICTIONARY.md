# 数据字典（DATA-DICTIONARY）

## 1. 农机档期变更事件 (`HarvestSlotDelta`)

| 字段名 | 类型 | 约束 / 取值范围 | 说明 |
| --- | --- | --- | --- |
| `machine_id` | `string` | 非空唯一编号 | 收割机设备编号，如 `HV-3709-001` |
| `model` | `string` | 非空字符串 | 农机型号，如 `Lovol-GM100`、`Kubota-PRO988Q` |
| `operator_team` | `string` | 非空字符串 | 跨区作业合作社或机手班组名称 |
| `drive_type` | `string` | `crawler` / `wheeled` | 行走底盘类型（履带式 / 轮式） |
| `header_width_m` | `float` | `(0.8, 15.0]` 有限实数 | 割台幅宽（米） |
| `feed_rate_kg_s` | `float` | `[1.0, 35.0]` 有限实数 | 额定喂入量（千克/秒） |
| `crops` | `list[str]` | 非空，`wheat`/`corn`/`rice`/`rapeseed`/`soybean` | 适配作业作物列表 |
| `county_code` | `string` | 6 位数字区划代码 | 目标作业县域代码，如 `320924`、`370983` |
| `lat` / `lon` | `float` | `lat ∈ [18, 54]`, `lon ∈ [73, 136]` | 作业集结地经纬度 |
| `reliability_score` | `float` | `[0.0, 1.0]` | 机具历史履约可靠度 |
| `seq_no` | `int` | `>= 0` | 增量事件单调序号，同窗去重取大值 |
| `window_start` | `string` | UTC ISO-8601 | 半开作业时间窗起点（包含） |
| `window_end` | `string` | UTC ISO-8601，`> window_start` | 半开作业时间窗终点（不包含） |

## 2. SQLite WAL 持久化表结构 (`harvest_wal_db.py`)

### 2.1 `harvest_epoch_state`（单例世代指针表）

| 列名 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| `id` | `INTEGER` | `PRIMARY KEY CHECK (id = 1)` | 单例行约束键 |
| `active_epoch` | `TEXT` | `NOT NULL` | 当前对外提供检索的活跃世代 ID |
| `healthy_epoch` | `TEXT` | `NOT NULL` | 最近一次健康验证通过的世代 ID |
| `config_hash` | `TEXT` | `NOT NULL` | 当前策略与世代绑定的 16 位十六进制摘要 |
| `revision` | `INTEGER` | `NOT NULL` | `BEGIN IMMEDIATE` 乐观锁版本号 |
| `circuit_open` | `INTEGER` | `0` 或 `1` | 熔断状态标记 |
| `updated_at` | `TEXT` | `NOT NULL` | 最近切换 UTC 时间 |

### 2.2 `harvester_tombstones`（坏机永久删标记表）

| 列名 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| `machine_id` | `TEXT` | `PRIMARY KEY` | 故障机具编号 |
| `fault_code` | `TEXT` | `NOT NULL` | 故障编码（如 `CLUTCH_SLIP_CRITICAL`） |
| `reason` | `TEXT` | `NOT NULL` | 故障描述与传感器超限说明 |
| `reverted_epoch` | `TEXT` | `NOT NULL` | 触发撤单时所处世代 |
| `permanent` | `INTEGER` | `0` 或 `1` | 永久不可复活标记 |
| `created_at` | `TEXT` | `NOT NULL` | 写入 UTC 时间 |

### 2.3 `harvest_sync_ledger`（同步与回滚凭证表）

| 列名 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| `event_id` | `TEXT` | `PRIMARY KEY` | 凭证唯一 ID |
| `event_type` | `TEXT` | `NOT NULL` | `EPOCH_PUBLISH` / `EPOCH_ROLLBACK` / `FAULT_REVERT` / `CIRCUIT_BREAK` |
| `epoch_id` | `TEXT` | `NOT NULL` | 目标世代 ID |
| `previous_epoch` | `TEXT` | `NOT NULL` | 变更前世代 ID |
| `config_hash` | `TEXT` | `NOT NULL` | 变更时活跃配置哈希 |
| `machine_id` | `TEXT` | `NOT NULL` | 关联故障机具编号或 `-` |
| `voucher_digest` | `TEXT` | `NOT NULL` | 64 位 SHA-256 防篡改摘要 |
| `detail_json` | `TEXT` | `NOT NULL` | 详细上下文 JSON |
| `created_at` | `TEXT` | `NOT NULL` | 凭证生成 UTC 时间 |

### 2.4 `harvest_county_slots`（县域档期 canonical 累计表）

累计合并的当前态事实表，每个有效档期槽位一行；重启时直读重建县域分片，不依赖增量叠层回放。

| 列名 | 类型 | 约束 | 说明 |
| --- | --- | --- | --- |
| `machine_id` | `TEXT` | `PRIMARY KEY (machine_id, window_start, window_end)` | 收割机设备编号 |
| `window_start` | `TEXT` | 主键组成 | 半开作业窗起点（UTC ISO-8601，包含） |
| `window_end` | `TEXT` | 主键组成 | 半开作业窗终点（UTC ISO-8601，不包含） |
| `county_code` | `TEXT` | `NOT NULL` | 6 位县域代码，带 `(county_code, window_start)` 索引 |
| `shard_id` | `TEXT` | `NOT NULL` | `county_code:g{lat_cell}_{lon_cell}` 网格分片键 |
| `seq_no` | `INTEGER` | `NOT NULL` | 该槽位最近一次写入的增量序号；跨批旧序号回写按机具高水位拦截 |
| `epoch_id` | `TEXT` | `NOT NULL` | 最近写入该槽位的发布世代 |
| `payload_json` | `TEXT` | `NOT NULL` | 完整 `HarvestSlotDelta` 规范化 JSON（含机型、幅宽、作物、坐标、可靠度） |
| `updated_at` | `TEXT` | `NOT NULL` | 最近 upsert 的 UTC 时间 |

### 2.5 `harvest_slot_segments`（世代分片行投影表）

按发布世代保存当次发布后全量有效分片行（`payload_json` 为 `export_shard_rows` 行，内嵌完整 delta）。它是世代投影与回滚重建来源：故障回滚到历史健康世代且内存快照缺失时，按 `epoch_id` 读取本表惰性重建分片。
