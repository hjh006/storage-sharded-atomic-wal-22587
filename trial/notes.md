# Implementation Notes — Sharded Replicated KV Storage Engine

## Architecture Summary

All changes are confined to `engine.py` using only the Python 3.9+ standard library (`copy`, `dataclasses`, `json`, `struct`, `sys`, `typing`, `zlib`).

### Key Components

1. **Framed CRC32 WAL (`VirtualDiskWAL`)**:
   - Every persistent record is encoded as canonical UTF-8 JSON (`sort_keys=True, separators=(",", ":")`) prefixed by a 12-byte big-endian header (`>4sII`: `b"WAL1"`, payload length, CRC32).
   - `recover_records()` scans from offset `0`, verifies remaining header size, magic, length bounds, CRC32, UTF-8 decoding, JSON parsing, and object (`dict`) type. On the first invalid frame it truncates `raw` in place at `offset`, returning `torn_records_discarded = 1` so re-running recovery is strictly idempotent (`0` additional discards).

2. **Committed Version History & Versioned Tombstones**:
   - Each replica stores `store[key][(epoch, version)] = VersionEntry(...)`, preserving full history for snapshot reads and anti-resurrection tombstones (`tombstone=True, value=None`).
   - Ordering across quorum reads, `delete` existence checks, `inspect_replica`, and `final_state` strictly uses `(epoch, version)`.
   - `REPAIR` records install missing `(epoch, version)` entries without advancing `promised_epoch`, ensuring lagging replicas remain subject to epoch fencing until explicitly fenced via `EPOCH` records.

3. **2PC Protocol & Crash Recovery**:
   - Coordinator WAL records `DECISION` (`COMMIT`/`ABORT`) and `TX_COMPLETE`; `active_prepared` stays strictly volatile in memory.
   - Replica WAL records `EPOCH`, `PREPARE`, `COMMIT`, `ABORT`, and `REPAIR`.
   - `batch_write` and `prepare_tx` deduplicate writes (last-write-wins), lock shards in ascending `shard_id` order and keys lexicographically, and abort already-prepared shards on any Phase 1 failure.
   - `batch_write` supports all 7 crash points (`mid_prepare`, `torn_wal_prepare`, `after_prepare_before_decision`, `torn_wal_decision`, `after_decision_before_apply`, `mid_apply`, `participant_crash_after_prepare`); `commit_tx` supports `torn_wal_decision`, `after_decision_before_apply`, and `mid_apply`.
   - `recover` restarts `"coord"` before replicas, replays valid WAL prefixes, rolls forward uncompleted `COMMIT` decisions by ascending `commit_seq` (writing `TX_COMPLETE` once every shard meets quorum), and resolves remaining in-doubt `PREPARE` locks (roll-forward if `COMMIT`, release if `ABORT`, presumed abort if absent from `decisions` and `active_prepared`, preserve if present in live `active_prepared`).

4. **Quorum, Partitions, Epoch Fencing & Snapshot Reads**:
   - Reachability requires both endpoints alive and in the same partition group.
   - `put`/`delete` enforce sender liveness, `STALE_EPOCH` fencing (durably persisting `EPOCH=max_promised` on stale `via_replica`), `INVALID_EPOCH`, quorum, coordinator reachability (when `via_replica` is set), `DUPLICATE_TX`, and `TX_CONFLICT`.
   - `get`/`batch_get` read only committed versions (never dirty `PREPARE` locks), perform durable full-union `REPAIR` before filtering to `snapshot_seq`, and pre-check quorum on all shards in `batch_get` to avoid partial reads.
   - `elect_leader` persists `EPOCH` across a reachable quorum, repairs missing committed version history across that quorum, and updates shard metadata when `new_epoch > shard.epoch`.

5. **Validation & Determinism**:
   - Strict argument validation rejects booleans wherever integers are expected (`isinstance(val, int) and not isinstance(val, bool)`), invalid node IDs, malformed `epochs` keys, duplicate partition nodes, and invalid `crash_point`/`crash_target` combinations.
   - `run()` deep-copies its input workload and clones mutable values stored in/returned from state so repeated executions are strictly immutable and deterministic.
