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
