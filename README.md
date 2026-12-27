# ClawHunt B6 基准仓库：`storage-sharded-atomic-wal-22587`

> **领域**：分布式存储（Distributed Storage） · **题型**：Feature Implementation · **难度**：专家（Expert）  
> **主题**：本地分片多副本 KV 存储引擎 — 跨分片原子批写（2PC + Framed CRC32 WAL）、多崩溃点与残缺 WAL 幂等恢复、多副本 Quorum 读写与墓碑读修复、网络分区与 Epoch Fencing 防脑裂、跨分片快照隔离与锁冲突处理  
> **订单编号**：Order #22587 · **作者**：PhoenAIx Studio · **运行依赖**：纯 Python 3.9+ 标准库（零第三方依赖，兼容 macOS 与 Linux）

---

## 1. 快速命令

```bash
# 查看全部 42 个隐藏评测用例及分值权重
python3 verify.py --list

# 完整验证 starter / solution / mutant（以及存在时的 trial）
python3 verify.py --all --skip-frozen

# 若已冻结 tests/frozen.json，执行完整校验（含 SHA-256 防篡改验证）
python3 verify.py --all

# 评测任意候选工作区目录（强制执行严格工作区范围检查）
python3 verify.py --candidate /path/to/candidate_workspace --skip-frozen

# 单独调试某一个隐藏用例
python3 verify.py --case core_tombstone_anti_resurrection_read_repair --skip-frozen

# 输出机器可读 JSON 报告
python3 verify.py --all --skip-frozen --json

# 运行 starter 基线测试与 CLI 冒烟测试
(cd starter && python3 -m unittest -v test_base.py && python3 engine.py sample.json)
```

---

## 2. 仓库结构与架构概览

```text
storage-sharded-atomic-wal-22587/
├── README.md                  # 本说明文档（中文总览、能力矩阵、用例表、评测指南）
├── task.md / instruction.md   # 盲测题目规范（两者字节级完全一致，严格不泄露隐藏用例与答案）
├── task.toml                  # Harbor 元数据配置
├── RUBRIC.md                  # 100 分可执行评分细则（60 分自动化 + 40 分结构化评审）
├── BLOCKING.md                # B0–B4 阻断项定义
├── SOURCES.md                 # 原创性声明、MIT 协议与 AI 模型训练/评测/改编授权
├── ENVIRONMENT.md             # 环境说明与 Docker/本地命令
├── verify.py                  # 自包含离线评测入口（无需 Docker）
├── environment/
│   └── Dockerfile             # Harbor 容器镜像（python:3.12-slim + starter/ -> /workspace）
├── starter/                   # 仅实现单分片单副本 put/get/delete 的起始骨架（8/8 基线单测已通过）
│   ├── engine.py              # 分片 KV + VirtualDiskWAL 骨架（340 行）
│   ├── sample.json            # CLI 冒烟测试工作负载
│   ├── test_base.py           # 8 个基线单测（在 starter 上已全部 PASS）
│   ├── SEED.txt               # 确定性种子标识（22587）
│   └── README.md
├── solution/                  # 参考实现与配套工程产出
│   ├── engine.py              # 完整实现的分片多副本 2PC/WAL/Quorum/Fencing 存储引擎
│   ├── test.py                # 18 个独立回归单测（覆盖全部 5 类功能、7 类崩溃点与随机守恒压测）
│   ├── notes.md               # 架构设计与协议不变量说明
│   ├── answer.patch           # starter/engine.py -> solution/engine.py 真实 unified diff
│   ├── solve.sh               # Harbor 参考解题脚本
│   └── review.json            # 对应 RUBRIC.md 的结构化评审记录
└── tests/                     # 独立离线评测套件
    ├── oracle.py              # 100% 独立的抽象事件日志协议参考模型（零 starter/solution 导入）
    ├── cases.py               # 42 个确定性隐藏用例（core 16 / edge 20 / legacy 6）
    ├── weights.json           # 60 自动化 + 40 结构化评审 = 100 分精确权重表
    ├── mutation.json          # 单 hunk 细微故障变异体（删除丢弃墓碑导致旧副本复活已删除键）
    ├── runner.py              # 临时目录隔离执行器（CLI、单测、确定性、输入不可变性、范围与防作弊）
    └── test.sh                # Harbor 评测钩子脚本
```

---

## 3. 五大核心分布式存储能力要求

| # | 能力模块 | `starter/engine.py` 现状 | `solution/engine.py` 完整实现 |
|---|---|---|---|
| 1 | **跨分片原子批写（2PC + CRC32 WAL）** | `batch_write` 返回 `NOT_IMPLEMENTED`；无事务协议与 WAL 持久化 | 基于 `WAL1` 帧头（魔数 + 长度 + `zlib.crc32`）的两阶段提交（`PREPARE` -> 协调者 `DECISION=COMMIT/ABORT` -> 参与者 `COMMIT` + 释锁 + `TX_COMPLETE`），支持全部 7 类崩溃注入点 |
| 2 | **崩溃恢复与幂等重放** | `crash`/`corrupt_wal`/`recover` 未实现；无校验和验证 | `crash` 清空易失内存仅保留 WAL 字节流；`recover` 逐帧校验魔数/长度/CRC32/JSON，截断残缺或位翻转尾部帧；按 Presumed Abort 规则回滚无有效 `COMMIT` 决议事务、幂等前滚已落盘 `COMMIT` 决议事务 |
| 3 | **多副本 Quorum 读写与读修复** | 仅写入 `r0` 且 `delete` 直接 `pop` 删除，无版本墓碑与读修复 | `R=3`（及任意 `R`）多数派 `quorum = R//2 + 1` 读写；按 `(epoch, version)` 全序比较并保留 `tombstone=True` 版本墓碑防已删键复活；读取时自动对落后副本落盘 `REPAIR` 帧 |
| 4 | **网络分区与 Epoch Fencing 防脑裂** | `partition`/`heal`/`elect_leader` 未实现，无任期围栏 | 少数派分区孤立主节点写/选主返回 `QUORUM_UNAVAILABLE`；多数派选主递增 `promised_epoch` 并同步日志；分区愈合后旧任期主节点写被立刻拦截返回 `STALE_EPOCH` 并落盘新任期围栏 |
| 5 | **快照隔离与并发锁冲突处理** | 无 `snapshot_seq`、无 `batch_get`、无预备锁隔离 | 全局单调 `commit_seq` + 每键完整版本历史支持跨分片 `snapshot_seq` 一致性读；未提交 `PREPARE` 对读不可见（无脏读）；冲突写返回 `TX_CONFLICT` 并原子回滚已获取分片锁，零锁泄漏 |

---

## 4. 42 个隐藏评测用例分布表（自动化 60 分）

| 分组 | 用例数 | 单题分值 | 分组总分 | 典型覆盖用例 |
|---|---:|---:|---:|---|
| **`core`** | 16 | 2.25 分 | **36.00 分** | `core_2pc_atomic_multi_shard_commit`, `core_2pc_crash_mid_prepare_aborts`, `core_2pc_crash_after_prepare_before_decision`, `core_2pc_crash_torn_wal_prepare`, `core_2pc_crash_torn_wal_decision`, `core_2pc_crash_after_decision_before_apply`, `core_2pc_crash_mid_apply_idempotent`, `core_2pc_participant_crash_after_prepare`, `core_recovery_idempotent_double_replay`, `core_wal_bitflip_crc32_rejection`, `core_quorum_write_and_read_repair`, `core_tombstone_anti_resurrection_read_repair`, `core_partition_minority_write_rejected`, `core_epoch_fencing_healed_stale_leader`, `core_lock_conflict_no_dirty_read_no_leak`, `core_cross_shard_snapshot_isolation` |
| **`edge`** | 20 | 0.70 分 | **14.00 分** | `edge_batch_write_duplicate_key_last_write_wins`, `edge_batch_write_single_shard_mid_prepare_and_mid_apply`, `edge_batch_write_partial_shard_stale_epoch_rollback`, `edge_batch_write_partial_shard_quorum_loss_rollback`, `edge_prepare_tx_participant_crash_keeps_active_lock`, `edge_prepare_tx_coord_crash_presumed_abort`, `edge_commit_tx_crash_points_and_recovery`, `edge_abort_tx_partitioned_replica_delayed_unlock`, `edge_delayed_rollforward_across_partition_and_crash`, `edge_quorum_loss_2_of_3_blocks_all_ops`, `edge_rf5_quorum_of_3_survives_2_failures`, `edge_read_repair_disabled_flag`, `edge_tombstone_delete_then_reinsert_then_delete_repair`, `edge_multi_epoch_failover_chain_and_invalid_epoch`, `edge_election_syncs_lagging_quorum_member`, `edge_tx_lifecycle_and_duplicate_tx_errors`, `edge_validation_bool_and_malformed_args`, `edge_partition_groups_explicit_multi_way_split`, `edge_snapshot_seq_zero_and_future_seq`, `edge_seeded_stress_transfer_and_crash_storm` |
| **`legacy`** | 6 | 2×2.0 + 4×1.5 | **10.00 分** | `legacy_single_shard_put_get_overwrite`, `legacy_multi_shard_crc32_routing`, `legacy_delete_and_reinsert_versions`, `legacy_delete_nonexistent_and_null_values`, `legacy_inspect_replica_and_final_state`, `legacy_invalid_args_and_unknown_op` |
| **合计** | **42** | — | **60.00 分** | 另加 [RUBRIC.md](RUBRIC.md) 中 40 分结构化工程评审 = **100.00 分** |

---

## 5. 候选人/模型评测指南

1. **盲测隔离**：仅将 `starter/` 目录与 `task.md`（或 `instruction.md`）提供给候选人/模型，严禁暴露 `tests/`、`solution/`、`RUBRIC.md` 或 `verify.py`。
2. **修改范围**：仅允许修改 `engine.py`，推荐补充独立回归测试 `test.py` 与设计说明 `notes.md`；禁止修改 `test_base.py`、`sample.json`、`SEED.txt` 或引入第三方依赖。
3. **自动评测**：运行 `python3 verify.py --candidate <candidate_dir>`（未冻结阶段可加 `--skip-frozen`），自动检验基线单测、候选人单测、CLI 冒烟、输入不可变性、确定性、严格文件范围、静态防作弊及全部 42 个隐藏用例。
4. **结构化评审**：参照 [RUBRIC.md](RUBRIC.md) 对 `Q1`/`Q2`/`T1`/`T2`/`T3`/`S`/`F`（共 40 分）评分，并结合 [BLOCKING.md](BLOCKING.md) 检查是否存在阻断项。
