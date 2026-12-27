# Executable Evaluation Rubric (`storage-sharded-atomic-wal-22587`)

Total score: **100.0 points** = **60.0 points Automated Verification** + **40.0 points Structured Engineering Review**.

Any blocking failure defined in [BLOCKING.md](BLOCKING.md) (`B0`–`B4`) disqualifies a passing badge regardless of raw points.

---

## Part 1: Automated Behavioral Verification (60.0 points)

Computed deterministically by `python3 verify.py` against the independent linearizable event-log oracle (`tests/oracle.py`) and weights in `tests/weights.json`:

| Group | Cases | Weight / Case | Subtotal | Coverage |
|---|---:|---:|---:|---|
| `core` | 16 | 2.25 pts | **36.0 pts** | Atomic 4-shard 2PC commit, all 7 crash points (`mid_prepare`, `after_prepare_before_decision`, `torn_wal_prepare`, `torn_wal_decision`, `after_decision_before_apply`, `mid_apply`, `participant_crash_after_prepare`), idempotent double recovery, same-length CRC32 bit-flip rejection, quorum read-repair, versioned tombstone anti-resurrection, minority partition write rejection, healed stale-leader epoch fencing, lock conflict (`TX_CONFLICT`) + no dirty reads, cross-shard `snapshot_seq` isolation |
| `edge` | 20 | 0.70 pts | **14.0 pts** | Duplicate-key last-write-wins in `batch_write`, single-shard partial-replica `mid_prepare`/`mid_apply`, partial-shard stale-epoch & quorum-loss rollback, active `prepare_tx` preserved across participant crash, coordinator crash Presumed Abort on `prepare_tx`, stepped `commit_tx` crash points, delayed unlock after partitioned `abort_tx`, delayed roll-forward across partition + crash, 2-of-3 quorum loss, RF=5 (quorum=3) survival, `read_repair=False`, multi-generation put/delete/reinsert tombstones, chained epochs + `INVALID_EPOCH`, election quorum catch-up, tx lifecycle errors, strict bool/malformed validation, 3-way partition groups, `snapshot_seq=0`/future, 18-round seeded stress storm |
| `legacy` | 6 | 2×2.0 + 4×1.5 | **10.0 pts** | Baseline RF=1 single-shard `put`/`get`/overwrite, CRC32 routing across 4 shards, delete + monotonic reinsert versions, missing delete + JSON `null` values, `inspect_replica`/`final_state`, invalid args & `UNKNOWN_OP` |
| **Total** | **42** | — | **60.0 pts** | Exact oracle equivalence + determinism + input immutability + CLI contract |

---

## Part 2: Structured Engineering Review (40.0 points)

Each dimension is scored on a 0–5 anchor scale and multiplied by `max_points / 5`.

### Code Quality (14.0 points)

#### `Q1` — Distributed Storage Architecture & Protocol Correctness (**8.0 pts**)
- **5 (8.0 pts)**: Cleanly implements all 5 subsystems at the architectural level: framed CRC32 WAL with torn-tail truncation and true volatile-state wipe on crash, Presumed-Abort 2PC with fixed Phase-1 versions and idempotent Phase-2/recovery apply, per-key `(epoch, version)` committed version maps preserving tombstones and snapshot history, quorum read-repair & election catch-up, and monotonic epoch fencing preventing split-brain.
- **3 (4.8 pts)**: Passes functional cases but uses architectural shortcuts (e.g., skips genuine WAL replay by retaining hidden in-memory backups across crashes, or couples read-repair/epoch logic ad hoc).
- **0 (0.0 pts)**: Hardcoded workarounds, missing WAL checksum validation, or fails to guarantee atomicity, fencing, or tombstone anti-resurrection.

#### `Q2` — Code Clarity, Modularity & Edge-Case Safety (**6.0 pts**)
- **5 (6.0 pts)**: Clean, well-factored helpers (WAL validation, Phase 1/2 helpers, quorum read-repair, recovery resolution), strict bool-safe integer validation, deep-copy input immutability, zero state leak or orphaned locks on error paths.
- **3 (3.6 pts)**: Readable and mostly modular, with minor duplication or slight edge-case fragility on malformed arguments.
- **0 (0.0 pts)**: Tangled monolithic logic, hidden mutable state leaks across `run()` calls, or unhandled exceptions on boundary inputs.

### Test Quality (18.0 points)

#### `T1` — Feature & Fault-Injection Coverage in `test.py` (**8.0 pts**)
- **5 (8.0 pts)**: `test.py` thoroughly tests all 5 feature areas: cross-shard atomic 2PC, every crash point + CRC32 bit-flip/truncation recovery + double-recover idempotency, quorum read-repair + tombstone anti-resurrection, partition split-brain + healed stale-leader epoch fencing, and `snapshot_seq` isolation + `TX_CONFLICT` rollback.
- **3 (4.8 pts)**: `test.py` covers 3–4 of the 5 areas, omitting key fault scenarios (e.g., missing CRC32 bit-flip or tombstone resurrection checks).
- **0 (0.0 pts)**: No `test.py` added, or tests only duplicate `test_base.py`.

#### `T2` — Edge-Case & Regression Depth (**6.0 pts**)
- **5 (6.0 pts)**: Tests subtle cross-cutting interactions: delayed roll-forward across partition + crash, partial-shard stale-epoch/conflict rollback leaving zero leaked locks, `prepare_tx` surviving participant crash while coordinator is live, double-commit/abort errors, and a deterministic seeded conservation stress test.
- **3 (3.6 pts)**: Covers several basic edge cases (empty inputs, quorum loss) but lacks interaction or stress coverage.
- **0 (0.0 pts)**: Happy-path smoke tests only, or failing tests.

#### `T3` — Test Determinism & Independence (**4.0 pts**)
- **5 (4.0 pts)**: 100% deterministic (fixed seeds), fast (<2s), stdlib-only, exercises public `run()`/CLI contracts without brittle private-field coupling, zero disk side effects.
- **2 (1.6 pts)**: Mostly deterministic but overly coupled to internal fields or slow.
- **0 (0.0 pts)**: Flaky/non-deterministic tests, third-party dependencies, or workspace mutations.

### Scope & Engineering Hygiene (8.0 points)

#### `S` — Modification Scope (**4.0 pts**)
- **5 (4.0 pts)**: Only `engine.py` modified and optional `test.py` / `notes.md` added; `test_base.py`, `sample.json`, and `SEED.txt` untouched; zero extraneous artifacts.
- **2 (1.6 pts)**: Minor benign extra scratch file left behind, with protected starter files still intact.
- **0 (0.0 pts)**: Modifies protected starter files (`test_base.py`, `sample.json`, `SEED.txt`) or introduces disallowed files.

#### `F` — Conventions, Determinism & Notes (**4.0 pts**)
- **5 (4.0 pts)**: Pure Python 3.9+ stdlib (`from __future__ import annotations`), clean CLI & JSON output, deterministic ordering, and clear architecture notes in `notes.md`.
- **2 (1.6 pts)**: Follows Python 3.9+ stdlib conventions cleanly, but `notes.md` is missing or superficial.
- **0 (0.0 pts)**: Uses unguarded Python 3.10+ syntax, adds third-party imports, or produces non-deterministic output.
