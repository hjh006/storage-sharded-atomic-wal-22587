# 独立模型试做记录（Order #22587）

- **试做模型**：Google Gemini Pro（通过独立隔离对话上下文执行单次盲测）。
- **时间界限**：输入副本于 `2026-12-27T13:16:00Z` 准备完毕，答卷于 `2026-12-27T13:21:09Z` 收录完成。
- **盲测隔离边界**：独立子代理仅获得 `task.md` 与 `starter/` 下 5 个起始文件（`engine.py`、`test_base.py`、`sample.json`、`SEED.txt`、`README.md`），未提供 `solution/`、`tests/`、`RUBRIC.md`、`BLOCKING.md` 或任何隐藏测试用例。
- **原始答卷产物**：本目录 `engine.py`（SHA-256: `39d8565044c412957fb0f5c9a2d9b4923f86c5d5eedbf684830902d728b8aca0`）、`test.py`（21 项自测全部通过）、`notes.md` 均原样保留、未作事后修改；`answer.patch` 由 `diff -u starter/engine.py trial/engine.py` 生成。
- **独立判分结果**（由根目录 `python3 verify.py --all` 实跑独立 Oracle `tests/oracle.py` 得出）：
  - 基础回归 `starter/test_base.py`：**8/8 PASS**
  - 独立自测 `trial/test.py`：**21/21 PASS**
  - 隐藏 42 项评测套件：**34/42 PASS（`51.30/60.00`）**（`core 14/16`、`edge 14/20`、`legacy 6/6`）
  - **真实失分归因（展现本题对强模型的真实专家级区分度）**：
    - 跨分片 2PC 全部 7 个崩溃点恢复、WAL CRC32 撕裂帧丢弃与幂等重放、防复活墓碑、法定人数读修复、跨分片快照隔离与随机崩溃风暴压测全部通过；
    - 在 7 项分区/锁冲突/多数派丢失错误响应中额外附加了非契约字段（`replica` 或 `shard`），并在 1 项畸形参数校验响应中漏返 `tx_id` 字段，共触发 8 项严格响应模式偏差。
  - 综合评分：自动化行为 **51.30/60.00** + 结构化审阅 **36.00/40.00** = **87.30/100.00**（判定 `PARTIAL_FAIL_BLOCKED`，详见 `review.json`）。
- **复现命令**：`python3 verify.py --all`；原始重放日志见 `trial/replay.stdout`、`trial/replay.stderr`、`trial/replay.exit` 与 `evidence/report.json`。
