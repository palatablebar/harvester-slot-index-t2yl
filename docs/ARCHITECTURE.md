# 架构与核心设计 · 农机跨区作业机具档期增量索引与坏机撤单回滚 (`harvester_slot_index`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `combine_feed_parser` | 跨区作业机具变更流解析、字段清洗、去重与半开时间窗 `[start, end)` 校验 | `src/harvester_slot_index/combine_feed_parser/contracts.py` `src/harvester_slot_index/combine_feed_parser/feed_scanner.py` `src/harvester_slot_index/combine_feed_parser/service.py` | `tests/test_combine_feed_parser.py` |
| `header_width_index` | 割台幅宽、喂入量、履带机型倒排段构建与显式规则优先级裁决 | `src/harvester_slot_index/header_width_index/contracts.py` `src/harvester_slot_index/header_width_index/width_postings.py` `src/harvester_slot_index/header_width_index/service.py` | `tests/test_header_width_index.py` |
| `county_grid_shard` | 县域经纬度网格分片、Tombstone 不可复活压缩与活跃 `config_hash` 绑定 | `src/harvester_slot_index/county_grid_shard/contracts.py` `src/harvester_slot_index/county_grid_shard/grid_sharding.py` `src/harvester_slot_index/county_grid_shard/service.py` | `tests/test_county_grid_shard.py` |
| `harvest_epoch_swap` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁切换活跃世代指针并广播刷新三模块 `config_hash` | `src/harvester_slot_index/harvest_epoch_swap/contracts.py` `src/harvester_slot_index/harvest_epoch_swap/epoch_wal_store.py` `src/harvester_slot_index/harvest_epoch_swap/service.py` | `tests/test_harvest_epoch_swap.py` |
| `clutch_fault_revert` | 脱粒离合/液压泵故障分级、永久 Tombstone 写入、健康世代回滚与撤单回滚单生成 | `src/harvester_slot_index/clutch_fault_revert/contracts.py` `src/harvester_slot_index/clutch_fault_revert/fault_compensator.py` `src/harvester_slot_index/clutch_fault_revert/service.py` | `tests/test_clutch_fault_revert.py` |
| `fleet_avail_retriever` | 多路分数 Z-Score/RRF 校准融合、极值平移 Softmax、空候选安全降级与批内一致性 | `src/harvester_slot_index/fleet_avail_retriever/contracts.py` `src/harvester_slot_index/fleet_avail_retriever/fleet_ranker.py` `src/harvester_slot_index/fleet_avail_retriever/service.py` | `tests/test_fleet_avail_retriever.py` |
| `harvest_sync_audit` | 世代切换/坏机撤单回滚 SHA-256 凭证存证与基于 `tempfile + os.replace` 的原子 JSON 导出 | `src/harvester_slot_index/harvest_sync_audit/contracts.py` `src/harvester_slot_index/harvest_sync_audit/sync_journal.py` `src/harvester_slot_index/harvest_sync_audit/service.py` | `tests/test_harvest_sync_audit.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | `M2`：农艺规则按字典顺序评估易导致低优促销规则覆盖高优安全规则；按 `(-priority, rule_id)` 显式排序并记录冲突审计 | `src/harvester_slot_index/header_width_index/width_postings.py:73` | `tests/test_header_width_index.py::TestHeaderWidthIndex::test_high_priority_paddy_crawler_lock_overrides_promo_rule` |
| INV-02 | `M1`：作业时间窗边界混用闭区间或未转 UTC 引发零宽/跨日重叠漏检；严格校验 `[start, end)` 与相邻无冲突衔接 | `src/harvester_slot_index/combine_feed_parser/contracts.py:34` | `tests/test_combine_feed_parser.py::TestCombineFeedParser::test_half_open_boundary_and_adjacent_slots` |
| INV-03 | `M4`：多发布者并发更新活跃世代指针易产生覆盖写；使用 SQLite WAL `BEGIN IMMEDIATE` 与 `revision` 乐观锁拒绝陈旧提交 | `src/harvester_slot_index/harvest_epoch_swap/epoch_wal_store.py:57` | `tests/test_harvest_epoch_swap.py::TestHarvestEpochSwap::test_optimistic_lock_rejects_stale_revision` |
| INV-04 | `M6`：Softmax 直接对大尺度 logit 求指数会导致 `OverflowError`；使用局部极值平移 `exp((x - max_x) / T)` 保证数值稳定 | `src/harvester_slot_index/fleet_avail_retriever/fleet_ranker.py:31` | `tests/test_fleet_avail_retriever.py::TestFleetAvailRetriever::test_stabilized_softmax_handles_extreme_logits` |
| INV-05 | `M6`：检索结果为空或熔断器开启时直接归约评分会抛出除零或空序列异常；返回 `degraded=True` 结构化空列表响应 | `src/harvester_slot_index/fleet_avail_retriever/service.py:62` | `tests/test_fleet_avail_retriever.py::TestFleetAvailRetriever::test_empty_candidates_returns_safe_degraded_response` |
| INV-06 | `M6`：空间邻近度 `[0, 1]`、农艺分 `[12, 60]` 与可靠度 `[70, 130]` 量纲差异悬殊；提供 Z-Score（含零方差保护）与 RRF 双校准融合 | `src/harvester_slot_index/fleet_avail_retriever/fleet_ranker.py:47` | `tests/test_fleet_avail_retriever.py::TestFleetAvailRetriever::test_zscore_and_rrf_calibration_balance_channel_scales` |
| INV-07 | `M6`：批处理跨请求共享缩放统计量会破坏单条检索确定性；隔离每条请求的校准上下文与平局序确保 `batch=1` 与 `batch=N` 一致 | `src/harvester_slot_index/fleet_avail_retriever/fleet_ranker.py:106` | `tests/test_fleet_avail_retriever.py::TestFleetAvailRetriever::test_batch_one_matches_batch_n_identically` |
| INV-08 | `M3/M4/M6/M7`：世代切换或故障回滚后下游持有旧 `config_hash` 会读到混合世代索引；发布/回滚/熔断时同步广播刷新至三模块并校验拒绝陈旧读 | `src/harvester_slot_index/harvest_epoch_swap/service.py:49` | `tests/test_end_to_end.py::TestEndToEndHarvesterIndex::test_config_hash_propagates_across_three_modules` |
| INV-09 | `M3`：整代替换不得清空未上报健康机具的原班次；增量按槽位键累计合并，跨批同机重叠与旧序号乱序回写必须拦截，重启后从 canonical 表完整恢复县域分片且 `slot_fingerprint` 与有效数量一致 | `src/harvester_slot_index/county_grid_shard/slot_merge.py` `src/harvester_slot_index/county_grid_shard/service.py:258` `src/harvester_slot_index/core/harvest_wal_db.py` (`harvest_county_slots`) | `tests/test_county_slot_release_recovery.py` |
