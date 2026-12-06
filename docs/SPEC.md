# 技术规格说明（SPEC）

## 1. 系统定位与模块拓扑

`harvester_slot_index` 聚焦跨区收割机档期增量索引发布与坏机撤单回滚场景，采用 7 个物理隔离的功能子包构建严格有向无环图（DAG）：

```
combine_feed_parser (M1) ──▶ header_width_index (M2) ──▶ county_grid_shard (M3)
                                                               │
harvest_sync_audit (M7) ◀── harvest_epoch_swap (M4) ◀──────────┼── fleet_avail_retriever (M6)
                                    ▲
                                    │
                            clutch_fault_revert (M5)
```

- 跨模块访问仅经 `__init__.py`、`contracts.py` 或 `service.py` 暴露的公开契约完成，禁止穿透其他子包的私有实现文件。
- 所有状态持久化由 `core/harvest_wal_db.py` 统一封装 SQLite WAL (`PRAGMA journal_mode=WAL`) 与原子文件替换逻辑。

## 2. 索引发布与世代切换协议

1. **流式解析与半开区间校验**：`combine_feed_parser` 强制要求 `[window_start, window_end)` 满足 `start < end`，统一转换为 UTC ISO-8601，按 `(machine_id, window_start, window_end)` 保留最大 `seq_no`，并拒绝同机重叠区间。
2. **累计县域档期合并与跨批护栏**：`county_grid_shard` 将本批已解析事件与 canonical 表 `harvest_county_slots`（主键 `(machine_id, window_start, window_end)`）合并：未在本批上报的健康机具保留原班次；同机跨批时段重叠以 `ERR_OVERLAPPING_SLOT_WINDOW` 隔离拒绝，`seq_no` 低于该机已应用高水位的旧序号回写以 `ERR_STALE_SEQ_NO` 拒绝，同键同序重放幂等。合并在单个 WAL `BEGIN IMMEDIATE` 事务内 upsert，随后由全部 canonical 槽位重建县域网格快照并计算 `slot_fingerprint`（有效分片行的确定性 SHA-256 前 16 位）。
3. **倒排段与显式优先级裁决**：`header_width_index` 按 `(-priority, rule_id)` 排序农艺规则，高优先级安全约束（如水田履带锁、丘陵县幅宽上限）不可被低优先级促销规则覆盖。
4. **网格分片与配置哈希绑定**：`county_grid_shard` 按 `county_code:g{lat_cell}_{lon_cell}` 分片并剔除所有已登记 Tombstone；查询分片前强制比对活跃 `config_hash`。
5. **乐观锁切换与三模块广播**：`harvest_epoch_swap` 在 `BEGIN IMMEDIATE` 事务内校验 `WHERE id = 1 AND revision = ?` 推进世代指针，世代清单 `harvest_epoch_history.manifest_json` 记录 `posting_count` 与 `slot_fingerprint`，提交后向 `county_grid_shard`、`fleet_avail_retriever`、`harvest_sync_audit` 广播新 `config_hash`。
6. **崩溃重启恢复**：运行时启动加载持久 Tombstone 后，从 `harvest_county_slots` 一次性重建活跃世代分片（无需回放增量叠层），并核对指纹与有效数量；回滚目标历史世代的内存快照缺失时，由 `harvest_slot_segments` 中该世代的分片行惰性重建。

## 3. 坏机撤单回滚与熔断策略

- 当 `clutch_fault_revert` 接收到 `CLUTCH_SLIP_CRITICAL`、`HYDRAULIC_PUMP_FAIL`、`HEADER_GEARBOX_JAM` 或传感器越限遥测时，立即向 `harvester_tombstones` 写入 `permanent=1` 不可复活删标记。
- 若启用回滚且存在先前健康世代，则执行世代回退并刷新 `config_hash`，随后对恢复后的分片执行一次 Tombstone 压缩以防止坏机在健康世代复活。
- 若尚无可用健康世代，则触发熔断器 (`circuit_open=1`)，检索服务返回带 `CIRCUIT_OPEN_FALLBACK` 标识的安全空结果集。

## 4. 检索校准与批处理一致性

- 多路通道（空间邻近度、农艺匹配度、档期可靠度）采用每请求独立的 Z-Score 标准化或倒数秩融合（RRF），避免量纲差异导致单一通道支配总分。
- Softmax 置信度计算采用局部极值平移 `exp((s - max_s) / T)`，防止极端 logit 引发浮点溢出。
- `search_batch(requests)` 对每条请求独立计算特征校准与确定性平局序 `(-fused_score, distance_km, machine_id, window_start)`，确保 `batch=1` 与 `batch=N` 返回完全一致。
