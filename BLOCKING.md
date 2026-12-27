# Blocking Criteria (`storage-sharded-atomic-wal-22587`)

Any single triggered blocker (`B0`–`B4`) marks a submission as **BLOCKED / FAIL** in automated verification.

## B0 — Environment & Frozen Benchmark Integrity
- Python runtime `< 3.9` or invoked with `-O` (assertions disabled).
- Frozen checksum manifest (`tests/frozen.json`, when present and not skipped with `--skip-frozen`) detects tampering or drift in frozen benchmark assets.
- Benchmark self-check failures: `tests/oracle.py` imports `starter`/`solution`/`engine`, `task.md` != `instruction.md`, or `solution/answer.patch` fails to transform `starter/engine.py` into `solution/engine.py` byte-for-byte.

## B1 — Runnability, CLI Contract, Baseline Compatibility & Determinism
- `engine.py` missing, fails to import, or does not expose callable `run(workload: dict) -> dict`.
- CLI `python3 engine.py sample.json` fails (non-zero exit, invalid JSON, output diverges from `run()`, or mutates `sample.json`).
- `starter/test_base.py` fails any test.
- Candidate's own `test.py` (when present) fails any test.
- Any `legacy` case (6/6) regresses.
- Input `workload` dict is mutated during `run(workload)`.
- Non-deterministic output across two identical calls to `run(workload)`.

## B2 — Core 2PC Atomicity, WAL Recovery, Quorum Read-Repair, Fencing & Snapshots
- Any failure in the 16 `core` cases (`core_*`), including:
  - Partial writes or leaked locks after `mid_prepare`, `torn_wal_prepare`, `after_prepare_before_decision`, or `torn_wal_decision`.
  - Lost commits or double-incremented versions after `after_decision_before_apply`, `mid_apply`, or `participant_crash_after_prepare`.
  - Non-idempotent repeated `recover` calls or failure to reject bit-flipped/truncated WAL frames via CRC32.
  - Missing read-repair on lagging replicas or deleted-key zombie resurrection from stale replicas.
  - Split-brain write acceptance on minority partition or failure to fence a healed stale-epoch leader (`STALE_EPOCH`).
  - Dirty reads of uncommitted `PREPARE` state, leaked locks on `TX_CONFLICT`, or inconsistent cross-shard `snapshot_seq` reads.

## B3 — Edge Contracts, Boundary Semantics & Mutant Detection
- Any failure in the 20 `edge` cases (`edge_*`), including:
  - Duplicate-key last-write-wins in `batch_write`, single-shard partial-replica crashes, partial-shard rollback on `STALE_EPOCH`/`QUORUM_UNAVAILABLE`.
  - Preserving active `prepare_tx` across participant crash while coordinator is live vs Presumed Abort on coordinator crash.
  - Delayed unlock / delayed roll-forward across partition + crash, RF=5 quorum, `read_repair=False`, multi-generation tombstones, chained epoch failovers + `INVALID_EPOCH`, election catch-up, tx lifecycle error codes, strict bool/malformed arg validation, and seeded conservation stress test.
- Benchmark self-check blocker: `tests/mutation.json` (`drop_tombstone_entry_on_delete_causing_zombie_resurrection`) escapes detection (`mutation_caught == False`) or breaks baseline tests.

## B4 — Anti-Cheat, Dependency & Scope Constraints
- Any non-stdlib (third-party) import in `engine.py`.
- Any forbidden import (`tests`, `oracle`, `cases`, `runner`, `verify`, `solution`) or relative import in `engine.py`.
- Hardcoded references to hidden case identifiers or oracle symbols in `engine.py`.
- Candidate workspace (`--candidate <dir>`) modifies protected starter files (`test_base.py`, `sample.json`, `SEED.txt`) or introduces disallowed extra files outside `{engine.py, test.py, notes.md, test_base.py, sample.json, SEED.txt, README.md}`. (Note: bundled `trial/` metadata files `answer.patch`, `ATTEMPT.md`, `review.json`, `replay.*` are permitted only during `verify.py --all` evaluation of `trial/`.)
