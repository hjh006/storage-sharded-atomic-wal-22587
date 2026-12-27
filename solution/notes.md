# Reference Design Notes (`storage-sharded-atomic-wal-22587`)

## Architecture Overview

`solution/engine.py` upgrades the single-replica starter skeleton into a deterministic, crash-recoverable sharded replicated KV storage engine using pure Python 3.9+ standard library primitives:

1. **Framed CRC32 Write-Ahead Log (`VirtualDiskWAL`)**
   - Every persistent state transition (`EPOCH`, `PREPARE`, `COMMIT`, `ABORT`, `REPAIR`, `DECISION`, `TX_COMPLETE`) is serialized as canonical UTF-8 JSON wrapped in a binary `WAL1` header (`>4sII`: magic, payload length, `zlib.crc32`).
   - On node restart (`recover`), `recover_valid_records()` linearly scans frames from byte 0, verifying magic bytes, length bounds, CRC32 checksum, and JSON structure. Any truncated or bit-flipped tail frame is truncated back to the last valid frame boundary (`torn_records_discarded += 1`), preserving all earlier committed records and making subsequent recoveries strict no-ops.

2. **Two-Phase Commit (2PC) with Presumed Abort & Crash-Point Recovery**
   - `batch_write` (and stepped `prepare_tx` / `commit_tx` / `abort_tx`) orders participating shards deterministically (`sorted(shard_ids)`), validates epoch fencing, quorum reachability, and per-key `PREPARE` locks across every participating shard, and fixes target versions during Phase 1 (`max_quorum_version + 1`).
   - If any shard fails Phase 1 (`STALE_EPOCH`, `INVALID_EPOCH`, `QUORUM_UNAVAILABLE`, `TX_CONFLICT`), all previously prepared shards are immediately aborted with WAL `ABORT` frames and released locks.
   - Coordinator durability hinges strictly on a valid CRC32 `DECISION=COMMIT` frame in `CoordWAL`:
     - Crashes before a valid decision (`mid_prepare`, `torn_wal_prepare`, `after_prepare_before_decision`, `torn_wal_decision`) trigger **Presumed Abort** on recovery, rolling back all prepared shards and clearing all locks.
     - Crashes after a valid decision (`after_decision_before_apply`, `mid_apply`, `participant_crash_after_prepare`) trigger **idempotent roll-forward** on recovery using the persisted `(epoch, version, commit_seq)` tuples so re-applying never double-increments versions or duplicates state.

3. **Quorum Writes/Reads, Versioned Tombstones & Read-Repair**
   - Every replica maintains a per-key committed version map keyed by `(epoch, version)`, preserving full snapshot history and explicit `tombstone=True` entries for deletes.
   - Because deleted keys retain versioned tombstones, a stale lagging replica returning after crash or partition cannot resurrect deleted keys; quorum reads compare `(epoch, version)`, suppress tombstoned winners (`found=False`), and push missing entries (including tombstones) via durable `REPAIR` WAL frames.

4. **Network Partitions & Monotonic Epoch Fencing**
   - `elect_leader` requires a live reachable quorum (`>= R // 2 + 1`), bumps `promised_epoch` durably via `EPOCH` WAL frames, and synchronizes committed history across the election quorum.
   - Isolated minority leaders fail writes with `QUORUM_UNAVAILABLE`; healed or stale leaders/clients attempting writes with `epoch < max_reachable_promised_epoch` are immediately fenced with `STALE_EPOCH` (updating the stale replica's durable `promised_epoch`).

5. **Snapshot Isolation & Lock Isolation**
   - Uncommitted `PREPARE` records remain strictly isolated from committed `store` state (no dirty reads).
   - Every committed mutation receives a globally monotonic `commit_seq`, enabling consistent cross-shard `get` and `batch_get` reads at any historical `snapshot_seq`.
