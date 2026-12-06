> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 农机跨区作业机具档期增量索引与坏机撤单回滚 (`harvester_slot_index`)

面向跨区收割机机具档期增量索引发布、多路检索校准排序及脱粒离合/液压坏机撤单回滚的零第三方依赖 Python 3.11 工程。

## 核心能力

- **纯 Python 3.11 标准库运行**：零第三方依赖，构建与运行仅使用 `sqlite3` (WAL)、`http.server`、`dataclasses`、`json`、`hashlib`、`tempfile` 等标准库。
- **跨区作业档期增量解析 (`combine_feed_parser`)**：校验半开作业时间窗 `[start, end)`、过滤经纬度越界与负值脏事件、按 `seq_no` 去重并拦截单机时间窗冲突。
- **县域档期累计合并与重启恢复 (`county_grid_shard`)**：发布按 `(machine_id, window_start, window_end)` 把增量 upsert 进 canonical 档期表 `harvest_county_slots`，未上报的健康机具保留原班次；跨批同机时段重叠（`ERR_OVERLAPPING_SLOT_WINDOW`）与旧序号乱序回写（`ERR_STALE_SEQ_NO`）逐条隔离拦截，精确同键同序重放幂等；检索按县码 + 时段召回并绑定 `config_hash`，重启后从 canonical 表 + 持久 Tombstone 完整重建县域分片，内容指纹 `slot_fingerprint` 与有效数量和世代清单一致。落盘采用「canonical 当前态 upsert + 每世代分片行投影」取舍：不做整段快照重建（避免快照随世代膨胀），也不做增量叠层回放（避免重启清理叠层），恢复为一次性直读。
- **割台幅宽与农艺规则倒排索引 (`header_width_index`)**：构建割台幅宽档位、喂入量分档、履带/轮式机型、作物与县域倒排段，并以显式规则优先级裁决消除低优规则覆盖高优安全规则的隐患。
- **县域网格分片与 Tombstone 压缩 (`county_grid_shard`)**：按县域与经纬度网格划分分片，支持永久删标记压缩与 `config_hash` 强校验。
- **SQLite WAL 乐观锁世代切换 (`harvest_epoch_swap`)**：通过 `BEGIN IMMEDIATE` 与 `revision` 乐观锁原子切换活跃世代指针，并将最新 `config_hash` 广播刷新至 `county_grid_shard`、`fleet_avail_retriever` 与 `harvest_sync_audit`。
- **坏机撤单回滚 (`clutch_fault_revert`)**：针对脱粒离合打滑、液压泵失压等故障生成撤单回滚单，写入不可复活 Tombstone 并回滚至健康世代。
- **多路检索校准排序 (`fleet_avail_retriever`)**：对空间邻近度、农艺匹配度与档期可靠度执行 Z-Score / RRF 多路校准融合、局部极值平移 Softmax、空候选安全返回及 `batch=1` 与 `batch=N` 一致性保障。
- **审计凭证与原子快照导出 (`harvest_sync_audit`)**：基于 SHA-256 生成不可篡改凭证，并通过 `tempfile` + `os.fsync` + `os.replace` 原子导出 JSON 快照。

## 快速运行

### 运行单元测试（60 项）

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 运行 CLI 演示与降级校验

```bash
PYTHONPATH=src python3 -m harvester_slot_index.cli demo
PYTHONPATH=src python3 -m harvester_slot_index.cli degraded
```

### 启动 HTTP 服务或 Docker Compose

```bash
PYTHONPATH=src python3 -m harvester_slot_index.server --host 127.0.0.1 --port 18706
```

或使用 Docker Compose：

```bash
docker compose up --build
```

默认宿主机映射端口 `18706 -> 8000`，数据库路径环境变量为 `HARVEST_DB_PATH=/app/var/harvester_index.db`。

## 档期发布合并与重启恢复约定

- **累计合并而非整代替换**：每次 `publish` 先经 M1 批内清洗，再由 `CountyGridShardService.merge_feed_slots` 与 canonical 档期表做跨批合并。新班次按槽位键 `(machine_id, window_start, window_end)` upsert；本批未出现的机具（含仅上报了下午增量的县域里前代上午班次）原样保留。
- **跨批写入护栏**：同机新窗与任意已存班次（含本批先前接受的班次）半开区间重叠时，该事件以 `ERR_OVERLAPPING_SLOT_WINDOW` 进入响应 `rejected`；`seq_no` 低于该机已应用高水位时以 `ERR_STALE_SEQ_NO` 拦截。同键同序的重复发布按幂等重放处理（`replayed_count`），不增长有效数量。被拦截事件不影响原班次与同批正常增量。
- **按县码与时段召回**：检索入口仍走 `/fleet/search`（县码 + 请求窗包含语义 + 半径空间通道 + 规则裁决 + 校准排序）；`CountyGridShardService.recall_county_slots(county_code, start, end, match_mode="overlap"|"contains")` 提供县码 + 半开时段的直接召回。
- **崩溃重启恢复**：`HarvesterIndexRuntime(db_path)` 启动时先加载 `harvester_tombstones`，再从 `harvest_county_slots` 重建活跃世代的县域分片，并用 `harvest_epoch_history` 清单中的 `slot_fingerprint` / `posting_count` 做一致性核对（结果在 `runtime.recovery_report` 与 `/healthz.recovery`）。`/healthz` 同时返回 `effective_slot_count`、`county_shard_count`、`slot_fingerprint`。
- **落盘取舍**：canonical 表只保留每个有效槽位一行（upsert），重启直读即可完整恢复，无需回放/压缩增量叠层；`harvest_slot_segments` 仍按世代保存当次发布的全量分片行作为世代投影，故障回滚到历史健康世代时可惰性重建该世代分片。

## HTTP 接口清单

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/healthz` | 服务健康状态与当前活跃世代 / `config_hash` |
| `GET` | `/routes` | 已注册 HTTP 路由清单 |
| `POST` | `/api/v1/harvester/feed/publish` | 增量档期流解析、分片构建与 WAL 世代切换 |
| `POST` | `/api/v1/harvester/fault/revert` | 坏机故障分级、永久 Tombstone 写入与世代回滚 |
| `POST` | `/api/v1/harvester/fleet/search` | 单条或批量跨区机具档期检索与多路校准排序 |
| `GET` | `/api/v1/harvester/audit/recent` | 查询近期世代切换与坏机撤单回滚凭证 |
