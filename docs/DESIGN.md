# 系统设计文档 · 农机跨区作业机具档期增量索引与坏机撤单回滚（`harvester_slot_index`）

## 1. 系统定位与架构概览

- **领域**：AI/ML - 搜索与推荐
- **工程定位**：农机跨区作业机具档期增量索引与坏机撤单回滚系统（纯 Python 3.11 标准库实现）
- **业务对象与输出**：对象：跨区收割机机具档期变更流与县域网格倒排段；结果：零冲突可约作业机具指针与脱粒离合坏机撤单回滚单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `combine_feed_parser` | 跨区作业机具变更流解析、字段清洗、去重与半开时间窗 `[start, end)` 校验 | 模块门面 `service.py` | `src/harvester_slot_index/combine_feed_parser/contracts.py` `src/harvester_slot_index/combine_feed_parser/feed_scanner.py` `src/harvester_slot_index/combine_feed_parser/service.py` | `tests/test_combine_feed_parser.py` |
| `header_width_index` | 割台幅宽、喂入量、履带机型倒排段构建与显式规则优先级裁决 | 模块门面 `service.py` | `src/harvester_slot_index/header_width_index/contracts.py` `src/harvester_slot_index/header_width_index/width_postings.py` `src/harvester_slot_index/header_width_index/service.py` | `tests/test_header_width_index.py` |
| `county_grid_shard` | 县域经纬度网格分片、Tombstone 不可复活压缩与活跃 `config_hash` 绑定 | 模块门面 `service.py` | `src/harvester_slot_index/county_grid_shard/contracts.py` `src/harvester_slot_index/county_grid_shard/grid_sharding.py` `src/harvester_slot_index/county_grid_shard/service.py` | `tests/test_county_grid_shard.py` |
| `harvest_epoch_swap` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁切换活跃世代指针并广播刷新三模块 `config_hash` | 模块门面 `service.py` | `src/harvester_slot_index/harvest_epoch_swap/contracts.py` `src/harvester_slot_index/harvest_epoch_swap/epoch_wal_store.py` `src/harvester_slot_index/harvest_epoch_swap/service.py` | `tests/test_harvest_epoch_swap.py` |
| `clutch_fault_revert` | 脱粒离合/液压泵故障分级、永久 Tombstone 写入、健康世代回滚与撤单回滚单生成 | 模块门面 `service.py` | `src/harvester_slot_index/clutch_fault_revert/contracts.py` `src/harvester_slot_index/clutch_fault_revert/fault_compensator.py` `src/harvester_slot_index/clutch_fault_revert/service.py` | `tests/test_clutch_fault_revert.py` |
| `fleet_avail_retriever` | 多路分数 Z-Score/RRF 校准融合、极值平移 Softmax、空候选安全降级与批内一致性 | 模块门面 `service.py` | `src/harvester_slot_index/fleet_avail_retriever/contracts.py` `src/harvester_slot_index/fleet_avail_retriever/fleet_ranker.py` `src/harvester_slot_index/fleet_avail_retriever/service.py` | `tests/test_fleet_avail_retriever.py` |
| `harvest_sync_audit` | 世代切换/坏机撤单回滚 SHA-256 凭证存证与基于 `tempfile + os.replace` 的原子 JSON 导出 | 模块门面 `service.py` | `src/harvester_slot_index/harvest_sync_audit/contracts.py` `src/harvester_slot_index/harvest_sync_audit/sync_journal.py` `src/harvester_slot_index/harvest_sync_audit/service.py` | `tests/test_harvest_sync_audit.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 规则优先级冲突仲裁 | `M2` | 农艺规则按字典顺序评估易导致低优促销规则覆盖高优安全规则；按 `(-priority, rule_id)` 显式排序并记录冲突审计 | `src/harvester_slot_index/header_width_index/width_postings.py:73` | `tests/test_header_width_index.py::TestHeaderWidthIndex::test_high_priority_paddy_crawler_lock_overrides_promo_rule` |
| 半开时间与数值区间边界 | `M1` | 作业时间窗边界混用闭区间或未转 UTC 引发零宽/跨日重叠漏检；严格校验 `[start, end)` 与相邻无冲突衔接 | `src/harvester_slot_index/combine_feed_parser/contracts.py:34` | `tests/test_combine_feed_parser.py::TestCombineFeedParser::test_half_open_boundary_and_adjacent_slots` |
| 并发更新乐观锁冲突拦截 | `M4` | 多发布者并发更新活跃世代指针易产生覆盖写；使用 SQLite WAL `BEGIN IMMEDIATE` 与 `revision` 乐观锁拒绝陈旧提交 | `src/harvester_slot_index/harvest_epoch_swap/epoch_wal_store.py:57` | `tests/test_harvest_epoch_swap.py::TestHarvestEpochSwap::test_optimistic_lock_rejects_stale_revision` |
| 极端得分数值溢出稳定性 | `M6` | Softmax 直接对大尺度 logit 求指数会导致 `OverflowError`；使用局部极值平移 `exp((x - max_x) / T)` 保证数值稳定 | `src/harvester_slot_index/fleet_avail_retriever/fleet_ranker.py:31` | `tests/test_fleet_avail_retriever.py::TestFleetAvailRetriever::test_stabilized_softmax_handles_extreme_logits` |
| 空集与零正样本安全评测 | `M6` | 检索结果为空或熔断器开启时直接归约评分会抛出除零或空序列异常；返回 `degraded=True` 结构化空列表响应 | `src/harvester_slot_index/fleet_avail_retriever/service.py:62` | `tests/test_fleet_avail_retriever.py::TestFleetAvailRetriever::test_empty_candidates_returns_safe_degraded_response` |
| 多路异构分数融合与位置纠偏 | `M6` | 空间邻近度 `[0, 1]`、农艺分 `[12, 60]` 与可靠度 `[70, 130]` 量纲差异悬殊；提供 Z-Score（含零方差保护）与 RRF 双校准融合 | `src/harvester_slot_index/fleet_avail_retriever/fleet_ranker.py:47` | `tests/test_fleet_avail_retriever.py::TestFleetAvailRetriever::test_zscore_and_rrf_calibration_balance_channel_scales` |
| 单条与拼批推理结果一致性 | `M6` | 批处理跨请求共享缩放统计量会破坏单条检索确定性；隔离每条请求的校准上下文与平局序确保 `batch=1` 与 `batch=N` 一致 | `src/harvester_slot_index/fleet_avail_retriever/fleet_ranker.py:106` | `tests/test_fleet_avail_retriever.py::TestFleetAvailRetriever::test_batch_one_matches_batch_n_identically` |
| 版本与参数变更缓存自动失效 | `M3/M4/M6/M7` | 世代切换或故障回滚后下游持有旧 `config_hash` 会读到混合世代索引；发布/回滚/熔断时同步广播刷新至三模块并校验拒绝陈旧读 | `src/harvester_slot_index/harvest_epoch_swap/service.py:49` | `tests/test_end_to_end.py::TestEndToEndHarvesterIndex::test_config_hash_propagates_across_three_modules` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **档期累计与恢复一致性**：县域档期按槽位键累计合并，未上报的健康机具班次不随世代替换清理；跨批重叠窗口与旧序号回写必须被拒绝且不污染 canonical 表；崩溃重启后县域分片从 `harvest_county_slots` 完整重建，内容指纹与有效数量同世代清单一致。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
