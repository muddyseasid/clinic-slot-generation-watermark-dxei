# 深度设计与验收登记

- 项目名称：体检中心号源增量索引发布与设备检修撤号回滚
- 领域方向：AI/ML - 搜索与推荐
- 运行形态：纯后端（CLI + 标准库 HTTP API，Python 3.11 零第三方依赖）
- 规模档位：精简（compact）
- 核心业务对象：多院区体检中心仪器排班号源增量流与时段分片索引 → 一致性可约号源发布快照与设备检修撤号回滚单

## 功能模块

| 编号 | 模块名称 | 核心职责 | 核心源码文件 | 独立测试 |
| --- | --- | --- | --- | --- |
| M1 | 排班增量流校验与时段拦截 | 半开时段 `[start, end)` 重叠拦截、按 `event_seq` 乱序去重合并、脏数据隔离 | `src/clinic_slot_index/schedule_feed_parser/contracts.py`, `src/clinic_slot_index/schedule_feed_parser/interval_validator.py`, `src/clinic_slot_index/schedule_feed_parser/service.py` | `tests/test_schedule_feed_parser.py` |
| M2 | 仪器分片倒排索引与签名缓存 | 按院区/模态/时段带构建 BM25 倒排分片，以 SHA-256 分片签名驱动缓存失效 | `src/clinic_slot_index/device_shard_index/contracts.py`, `src/clinic_slot_index/device_shard_index/shard_builder.py`, `src/clinic_slot_index/device_shard_index/service.py` | `tests/test_device_shard_index.py` |
| M3 | WAL 世代指针乐观锁切换 | SQLite WAL 世代状态管理、CAS 乐观锁指针原子切换与历史世代回退 | `src/clinic_slot_index/slot_gen_switcher/contracts.py`, `src/clinic_slot_index/slot_gen_switcher/generation_engine.py`, `src/clinic_slot_index/slot_gen_switcher/service.py` | `tests/test_slot_gen_switcher.py` |
| M4 | 多路检索规划与数值稳定重排 | 活跃世代检索、Log-Sum-Exp 稳定融合、空集退化、异构通道归一与批不变检索 | `src/clinic_slot_index/exam_query_planner/contracts.py`, `src/clinic_slot_index/exam_query_planner/ranker_engine.py`, `src/clinic_slot_index/exam_query_planner/service.py` | `tests/test_exam_query_planner.py` |
| M5 | 设备检修紧急撤号与回滚控制 | 仪器突发故障定点撤号或回退至洁净世代，签发防重放 SHA-256 撤号凭单 | `src/clinic_slot_index/outage_revoke_ctrl/contracts.py`, `src/clinic_slot_index/outage_revoke_ctrl/revoke_controller.py`, `src/clinic_slot_index/outage_revoke_ctrl/service.py` | `tests/test_outage_revoke_ctrl.py` |
| M6 | 失效墓碑清理与分片压缩 | 过期半开时段摘除、撤号墓碑物理清理与分片倒排压缩发布 | `src/clinic_slot_index/stale_slot_reaper/contracts.py`, `src/clinic_slot_index/stale_slot_reaper/reaper_engine.py`, `src/clinic_slot_index/stale_slot_reaper/service.py` | `tests/test_stale_slot_reaper.py` |
| M7 | 号源守恒台账与原子快照导出 | 幽灵倒排检出、活跃时段重叠复验、血缘链重放校验与原子 JSON 快照导出 | `src/clinic_slot_index/clinic_ledger_audit/contracts.py`, `src/clinic_slot_index/clinic_ledger_audit/ledger_auditor.py`, `src/clinic_slot_index/clinic_ledger_audit/service.py` | `tests/test_clinic_ledger_audit.py` |
| M8 | 有界序号水位与防僵尸/防陈旧守卫 | 终端序号水位拦截死号复活、流级高水位拦截陈旧补包、容量硬顶有界降级 | `src/clinic_slot_index/stream_seq_guard/contracts.py`, `src/clinic_slot_index/stream_seq_guard/guard_engine.py`, `src/clinic_slot_index/stream_seq_guard/service.py` | `tests/test_stream_seq_guard.py`, `tests/test_zombie_revival_e2e.py` |

## 跨模块状态传播

1. `schedule_feed_parser`（M1）校验并产出无重叠、按序号合并的 `NormalizedSlotRecord` 集合。
2. `slot_gen_switcher`（M3）在 SQLite WAL 事务内调用 `device_shard_index`（M2）写入 `slot_records`、`shard_postings` 与 `shard_signatures`，再经 CAS 乐观锁切换 `active_pointer` 并递增 `pointer_epoch`。
3. `outage_revoke_ctrl`（M5）与 `stale_slot_reaper`（M6）基于当前活跃世代执行设备撤号/回滚或过期压缩，经 M3 提交新世代并同步触发 M2 分片签名更新与缓存失效。
4. `exam_query_planner`（M4）严格锁定当前活跃世代与分片签名读取倒排索引，防止读到陈旧分片或已撤号幽灵号源。
5. `clinic_ledger_audit`（M7）核验活跃世代零幽灵倒排、零重叠排班、守恒平衡与血缘完整，并经临时文件 `fsync + os.replace` 原子导出发布快照。
6. `stream_seq_guard`（M8）在发布流水线最前端执行陈旧补包裁决（时窗 + 流级高水位），再以终端序号水位对 M1 解析事件做僵尸筛查；M5 撤号与 M6 清理提交新世代后写入/抬高终端水位，M7 审计交叉核验活跃号源不低于其终端水位，查号入口据此持续零僵尸。

## 陷阱登记

| 陷阱编号 | 场景与风险说明 | 处理位置 | 验证测试 |
| --- | --- | --- | --- |
| TRAP-23 | 半开时段 `[start_min, end_min)` 边界：相邻号源 `[480, 510)` 与 `[510, 540)` 不冲突，重叠或零长时段必须拦截 | `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:25`, `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:269` | `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_adjacent_half_open_windows_do_not_conflict_trap23`, `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_overlapping_and_zero_length_intervals_rejected_trap23` |
| TRAP-25 | 增量事件乱序、重复或滞后到达：按 `event_seq` 单调收敛，同序号下 `DELETE > UPDATE > UPSERT` 幂等裁决 | `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:79` | `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_out_of_order_and_equal_seq_delete_tiebreak_trap25`, `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_stale_event_below_baseline_seq_is_superseded_trap25` |
| TRAP-26 | 并发发布或回滚写覆盖：SQLite `BEGIN IMMEDIATE` 内校验 `(generation_id, pointer_epoch)` 乐观锁 CAS，防止 ABA 覆盖 | `src/clinic_slot_index/slot_gen_switcher/generation_engine.py:144`, `src/clinic_slot_index/slot_gen_switcher/service.py:128` | `tests/test_slot_gen_switcher.py::TestSlotGenSwitcher::test_stale_cas_writer_blocked_by_optimistic_lock_trap26`, `tests/test_slot_gen_switcher.py::TestSlotGenSwitcher::test_stale_epoch_cas_blocked_even_on_same_generation_trap26` |
| TRAP-31 | 极端融合 Logit 导致指数溢出或 NaN：采用最大值平移的 `stable_logsumexp` 与稳定 Softmax 计算概率 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:21`, `src/clinic_slot_index/exam_query_planner/ranker_engine.py:36` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_extreme_logits_do_not_overflow_or_produce_nan_trap31` |
| TRAP-43 | 过滤后无号源或空索引查询触发空序列异常：返回结构化空结果与 `empty_reason` 及同模态备选计数 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:133`, `src/clinic_slot_index/exam_query_planner/service.py:60` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_empty_filter_result_returns_graceful_response_trap43`, `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_empty_genesis_generation_handled_safely_trap43` |
| TRAP-50 | 多路检索异构量纲（BM25 / 紧急度 / 负载亲和 / 路程惩罚）：每路独立做带零跨度保护的 `[0, 1]` 归一化，避免高量级通道淹没相关性 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:54` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_heterogeneous_channel_scale_normalization_preserves_bm25_trap50`, `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_zero_span_channel_normalizes_without_division_by_zero_trap50` |
| TRAP-53 | 批检索结果漂移：批量检索逐条隔离归一化与打分，确保 `query_batch` 与 `query_one` 在任意顺序下输出完全一致 | `src/clinic_slot_index/exam_query_planner/service.py:122` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_batch_invariance_matches_single_query_exactly_trap53` |
| TRAP-54 | 分片缓存陈旧命中返回已撤号槽位：每次读取对照 SQLite WAL 实时的 `shard_digest`，签名漂移即刻驱逐缓存并重载 | `src/clinic_slot_index/device_shard_index/shard_builder.py:165`, `src/clinic_slot_index/device_shard_index/service.py:228` | `tests/test_device_shard_index.py::TestDeviceShardIndex::test_stale_cache_auto_invalidates_when_wal_digest_changes_trap54`, `tests/test_device_shard_index.py::TestDeviceShardIndex::test_explicit_generation_invalidation_clears_cached_shards_trap54` |
| TRAP-60 | 撤号/清理后丢失序号水位，迟到低序号补包让已撤死号复活进倒排：以有界 `slot_seq_watermarks` 终端水位拦截 `event_seq <= terminal_event_seq` 的 UPSERT/UPDATE（物理清理后水位仍保留），DELETE 幂等放行；水位超 `max_slot_watermarks` 才按最旧序号降级淘汰 | `src/clinic_slot_index/stream_seq_guard/guard_engine.py:75`, `src/clinic_slot_index/stream_seq_guard/service.py:177`, `src/clinic_slot_index/clinic_ledger_audit/ledger_auditor.py:42` | `tests/test_stream_seq_guard.py::TestGuardEngine::test_low_and_equal_seq_zombie_mutations_are_blocked`, `tests/test_zombie_revival_e2e.py::TestZombieResurrectionGuardE2E::test_late_low_seq_update_does_not_resurrect_via_service`, `tests/test_clinic_ledger_audit.py::TestClinicLedgerAudit::test_detects_resurrected_zombie_against_terminal_watermark` |
| TRAP-61 | 超容忍时窗的陈旧排班补包或低于流级高水位的回放包推进无效世代：发布前按 `emitted_at` 时窗与 `source_system` 高水位整包裁决，拦截即抛 `StaleFeedError` 且不暂存/不晋升，流级高水位仅在序号严格增大时推进 | `src/clinic_slot_index/stream_seq_guard/guard_engine.py:34`, `src/clinic_slot_index/stream_seq_guard/service.py:109`, `src/clinic_slot_index/cli.py:79` | `tests/test_stream_seq_guard.py::TestGuardEngine::test_staleness_tolerance_window_and_stream_hwm`, `tests/test_zombie_revival_e2e.py::TestZombieResurrectionGuardE2E::test_stale_packet_outside_tolerance_window_advances_no_generation`, `tests/test_zombie_revival_e2e.py::TestZombieGuardHttpAcceptance::test_http_query_and_audit_confirm_zero_zombies_after_late_packets` |
