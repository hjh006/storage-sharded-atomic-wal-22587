# Task: Sharded Replicated KV Storage Engine — Atomic Cross-Shard 2PC, WAL Crash Recovery, Epoch Fencing & Quorum Read-Repair

## 1. Objective

You are given a starter skeleton (`engine.py`) for a deterministic simulated **Sharded Replicated Key-Value Storage Engine**. Currently, `engine.py` only implements un-replicated single-shard `put`, `get`, `delete`, and `inspect_replica` on replica `0`, with no WAL durability, no two-phase commit (2PC), no crash recovery, no quorum replication/read-repair, no versioned tombstones, no network partitions/epoch fencing, and no snapshot isolation.

Implement the complete feature set in `engine.py` (pure **Python 3.9+ standard library only**, `from __future__ import annotations`, zero third-party packages) so that all baseline tests (`test_base.py`) continue to pass and every distributed storage feature below conforms strictly to this specification.

---

## 2. Constraints & Workspace Rules

- **Allowed modifications**: Edit `engine.py`. You are strongly encouraged to add your own independent regression test suite in `test.py` and concise architectural notes in `notes.md`.
- **Protected starter files**: Do **NOT** modify `test_base.py`, `sample.json`, or `SEED.txt`, and do not leave extraneous files in the workspace.
- **Runtime & Purity**:
  - Python `>= 3.9`, standard library only (no third-party imports, no relative imports).
  - `run(workload: dict) -> dict` MUST NOT mutate the input `workload` dict.
  - Output MUST be 100% deterministic across repeated calls with identical inputs.
  - CLI entrypoint `python3 engine.py <workload.json>` MUST emit valid JSON identical to `run(workload)` and leave `<workload.json>` untouched.

---

## 3. Cluster Topology, Routing, Framing & Versioning Model

### 3.1 Configuration (`workload["config"]`)
- `num_shards`: positive integer (default `4`), indexed `0 .. num_shards - 1`.
- `replication_factor` (`R`): positive integer (default `3`), indexed `0 .. R - 1`.
- `quorum`: `R // 2 + 1`.
- `key_shards`: optional dict `Dict[str, int]` overriding shard assignment for specific keys (`0 <= shard < num_shards`).
- **Deterministic shard routing (`route_key`)**:
  - If `key` is in `key_shards`, `shard = int(key_shards[key]) % num_shards`.
  - Otherwise, `shard = (zlib.crc32(key.encode("utf-8")) & 0xFFFFFFFF) % num_shards`.
- **Node IDs**:
  - Coordinator: `"coord"`.
  - Replica `r` of shard `s`: `f"s{s}-r{r}"` (e.g., `"s0-r0"`, `"s0-r1"`, `"s0-r2"`).
- **Initial cluster state**:
  - All nodes are alive (`crashed = False`) and in partition group `0` (fully connected).
  - Every shard starts with `epoch = 1`, `leader = 0`.
  - Every replica starts with `promised_epoch = 1`, empty store, and empty prepared locks.
  - Coordinator starts with `commit_seq = 0`, `next_commit_seq = 1`.

### 3.2 Physical WAL Framing & Checksums (`VirtualDiskWAL`)
- Each node (`"coord"` and every `"s{s}-r{r}"`) owns a persistent byte-oriented WAL (`bytearray`).
- Every durable record is appended as a length-and-CRC32 framed record:
  - Header (`12` bytes, big-endian `>4sII`): `WAL_MAGIC = b"WAL1"`, `length = len(payload)`, `crc32 = zlib.crc32(payload) & 0xFFFFFFFF`.
  - Payload: canonical UTF-8 JSON (`json.dumps(record, sort_keys=True, separators=(",", ":"))`).
- **Recovery validation**: On restart of a crashed node, scan its WAL from byte offset `0`:
  - Verify remaining bytes `>= 12`, `magic == b"WAL1"`, `offset + 12 + length <= len(raw)`, `zlib.crc32(payload) & 0xFFFFFFFF == stored_crc`, and payload decodes as a valid UTF-8 JSON object (`dict`).
  - On the **first** truncated or corrupted frame (short header, bad magic, truncated payload, CRC32 mismatch, or invalid JSON), **stop scanning and truncate the WAL buffer to `offset`** (discarding the torn/corrupted tail), counting `1` torn record discarded for that node.
  - All valid frames preceding `offset` MUST be replayed intact.
  - Because the torn tail is truncated on the first recovery, a subsequent `recover` call discards `0` additional torn records and is strictly idempotent.

### 3.3 Committed Version History, Tombstones & Total Order
- Every committed mutation (`put`, `delete`, `batch_write`, `commit_tx`) receives:
  - A globally monotonically increasing integer `commit_seq` (`1, 2, 3, ...`) assigned by the coordinator at the durable `DECISION=COMMIT` point. Failed/aborted transactions do NOT advance `commit_seq`.
  - Per key `k`, a strictly increasing integer `version = max_committed_version_on_quorum(k) + 1` (computed during Phase 1 across reachable replicas of the shard; default prior version is `0`, so the first write/delete gets `version = 1`).
  - The shard write `epoch` (`>= 1`).
- Each replica persists a per-key committed version map keyed by `(epoch, version)` storing `(epoch, version, commit_seq, value, tombstone)`.
- **Versioned Tombstones (Anti-Resurrection)**:
  - `delete` MUST persist an explicit entry with `tombstone = True, value = None` at `(epoch, version, commit_seq)` rather than erasing the key from the replica's store.
  - When quorum reads compare versions across replicas, entries are ordered strictly by `(epoch, version)`. Thus a newer tombstone `(E, v2, tombstone=True)` strictly dominates an older live value `(E, v1, value="x")` (`v2 > v1`) on a lagging replica and prevents deleted-key resurrection.
  - Re-inserting a deleted key continues monotonic `version` (`v2 + 1`).

### 3.4 Network Reachability
- Two nodes `A` and `B` can communicate iff `not crashed[A]`, `not crashed[B]`, and `partition_group[A] == partition_group[B]`.
- Reachable replicas of shard `s` from `sender` are all non-crashed replicas of shard `s` in `sender`'s partition group, ordered by ascending replica index (`0 .. R - 1`).

---

## 4. Exact Operation Specifications

`run(workload)` executes `workload["operations"]` sequentially (`index = 0, 1, ...`) and returns:
```json
{
  "results": [ ... ],
  "final_state": { ... }
}
```
Every result object MUST contain `"index"` (int), `"op"` (str), and `"ok"` (bool). On failure (`"ok": false`), it MUST contain `"error"` (one of the exact error codes below).

### Canonical Error Codes
- `INVALID_ARG` — missing, wrong-type, boolean-for-int, out-of-range, or malformed arguments. (Remember: in Python `isinstance(True, int)` is `True`; booleans MUST be rejected wherever an integer is expected.)
- `UNKNOWN_OP` — unrecognized `"op"` name.
- `COORDINATOR_DOWN` — `"coord"` is currently crashed when required.
- `NODE_DOWN` — explicitly targeted `via_replica` or `elect_leader` candidate replica is crashed.
- `QUORUM_UNAVAILABLE` — fewer than `quorum` (`R // 2 + 1`) reachable live replicas are available for a required shard (or `"coord"` is unreachable from `via_replica` on a write).
- `STALE_EPOCH` — effective write epoch `< max(promised_epoch)` on reachable shard replicas, or explicit `elect_leader` `epoch <= max(promised_epoch)`.
- `INVALID_EPOCH` — explicitly supplied write `epoch > max(promised_epoch)` on reachable shard replicas.
- `TX_CONFLICT` — one or more target keys are currently locked by another active `PREPARE` transaction on any reachable replica.
- `DUPLICATE_TX` — `tx_id` already exists in coordinator decisions or active prepared transactions.
- `TX_NOT_FOUND` — `commit_tx` / `abort_tx` references an unknown `tx_id`.
- `TX_ALREADY_COMMITTED` — `commit_tx` / `abort_tx` references a `tx_id` already committed.
- `TX_ALREADY_ABORTED` — `commit_tx` / `abort_tx` references a `tx_id` already aborted.
- `CRASHED` — a crash point halted transaction execution before completion.

---

### 4.1 `put` & `delete` (Single-Shard Replicated, Fenced, Durable Writes)
- **Input**:
  - `put`: `{"op": "put", "key": str, "value": Any, "epoch"?: int, "via_replica"?: int, "tx_id"?: str}`
  - `delete`: `{"op": "delete", "key": str, "epoch"?: int, "via_replica"?: int, "tx_id"?: str}`
  - Validation: `key` non-empty `str`; `value` present for `put`; optional `epoch` integer `>= 1`; optional `via_replica` integer `0 <= r < R`; optional `tx_id` non-empty `str` (defaults to `f"tx-{index}"`). Invalid args return `{"index": idx, "op": op, "ok": false, "error": "INVALID_ARG"}`.
- **Execution order**:
  1. Sender check: if `via_replica` is omitted, sender is `"coord"` (if crashed -> `COORDINATOR_DOWN`); else sender is `f"s{shard}-r{via_replica}"` (if crashed -> `NODE_DOWN`).
  2. Find `reachable` live replicas of `shard` from `sender`. Let `max_promised = max(r.promised_epoch for r in reachable, default=0)`.
  3. Determine effective `write_epoch`:
     - If explicit `epoch` supplied -> `epoch`.
     - Else if `via_replica` supplied -> `shard.replicas[via_replica].promised_epoch`.
     - Else -> `max_promised` (if `reachable`, else `shard.epoch`).
  4. **Epoch fencing check**:
     - If `reachable` and `write_epoch < max_promised`: if `via_replica` is set and its `promised_epoch < max_promised`, durably update that replica's `promised_epoch = max_promised` via an `EPOCH` WAL record (fencing the stale leader!). Return `STALE_EPOCH`.
     - If explicit `epoch` was supplied and `reachable` and `write_epoch > max_promised`: return `INVALID_EPOCH`.
  5. **Quorum check**: if `len(reachable) < quorum` -> return `QUORUM_UNAVAILABLE`.
  6. **Coordinator reachability** (when `via_replica` is set): if `"coord"` is crashed -> `COORDINATOR_DOWN`; if `sender` cannot communicate with `"coord"` -> `QUORUM_UNAVAILABLE`.
  7. **Duplicate tx check**: if `tx_id` is in coordinator `decisions` or `active_prepared` -> `DUPLICATE_TX`.
  8. **Lock conflict check**: if any `r in reachable` holds an active `PREPARE` lock on `key` for another `tx_id` -> `TX_CONFLICT`.
  9. **Durable write**: compute `new_version = max(key_version on reachable, default=0) + 1`; for `delete`, compute `existed = (highest (epoch, version) entry on reachable exists and is not a tombstone)`. Persist `PREPARE` on all `reachable`, `DECISION=COMMIT` (assigning `commit_seq`) on `"coord"`, `COMMIT` on all `reachable` (applying entry & clearing prepared lock), and `TX_COMPLETE` on `"coord"`.
- **Error output** (after key validation): `{"index": idx, "op": op, "ok": false, "key": key, "shard": shard, "error": CODE}`.
- **Success output (`put`)**:
  ```json
  {"index": 0, "op": "put", "ok": true, "key": "k1", "shard": 0, "version": 1, "epoch": 1, "commit_seq": 1, "written_replicas": ["s0-r0", "s0-r1", "s0-r2"]}
  ```
- **Success output (`delete`)**: Same fields as `put`, plus `"existed": bool`.

---

### 4.2 `get` (Quorum Read, Snapshot Isolation & Read-Repair)
- **Input**: `{"op": "get", "key": str, "snapshot_seq"?: int, "read_repair"?: bool, "via_replica"?: int}`
  - Validation: `key` non-empty `str`; optional `snapshot_seq` integer `>= 0`; optional `read_repair` `bool` (default `true`); optional `via_replica` integer `0 <= r < R`.
- **Behavior**:
  1. Sender check (`COORDINATOR_DOWN` if `via_replica` omitted and `"coord"` crashed; `NODE_DOWN` if `via_replica` crashed).
  2. Find `reachable` live replicas of `shard` from `sender`. If `len(reachable) < quorum` -> `QUORUM_UNAVAILABLE`.
  3. Build the union of committed version entries for `key` across `reachable`, keyed by `(epoch, version)`. Uncommitted `PREPARE` entries MUST NEVER be visible (no dirty reads).
  4. **Read-repair**: If `read_repair` is `true` and the union is non-empty, for each `r in reachable` (ascending replica index): find every `(epoch, version)` in the union missing from `r`'s committed store (sorted ascending), persist durable `REPAIR` WAL frames on `r`, install them into `r.store[key]` (including tombstones!), and record `r.node_id` in `repaired_replicas`.
  5. **Select winner**:
     - If `snapshot_seq` is omitted/`None`: pick the entry in the union with maximum `(epoch, version)`.
     - If `snapshot_seq` is specified: filter union to entries with `commit_seq <= snapshot_seq` and pick maximum `(epoch, version)`.
  6. If no candidate exists OR `winner.tombstone == True`:
     `found = false, value = null, version = null, epoch = null, commit_seq = null`.
     Otherwise:
     `found = true, value = winner.value, version = winner.version, epoch = winner.epoch, commit_seq = winner.commit_seq`.
- **Success output**:
  ```json
  {"index": 1, "op": "get", "ok": true, "key": "k1", "shard": 0, "found": true, "value": "v1", "version": 1, "epoch": 1, "commit_seq": 1, "repaired_replicas": ["s0-r2"]}
  ```

---

### 4.3 `batch_get` (Atomic Cross-Shard Quorum / Snapshot Read)
- **Input**: `{"op": "batch_get", "keys": list[str], "snapshot_seq"?: int, "read_repair"?: bool}`
  - Validation: `keys` non-empty list of non-empty strings; optional `snapshot_seq` integer `>= 0`; optional `read_repair` `bool` (default `true`).
- **Behavior**:
  - Requires `"coord"` alive (`COORDINATOR_DOWN`).
  - Pre-checks quorum on every unique shard needed by `keys`; if any lacks quorum -> returns `{"index": idx, "op": "batch_get", "ok": false, "error": "QUORUM_UNAVAILABLE"}` without partial reads.
  - Reads each key in input order using the `get` quorum/snapshot/read-repair rules.
- **Success output**:
  ```json
  {
    "index": 2,
    "op": "batch_get",
    "ok": true,
    "items": [
      {"key": "k0", "shard": 0, "found": true, "value": "v0", "version": 1, "epoch": 1, "commit_seq": 1}
    ],
    "repaired_replicas": ["s0-r2"]
  }
  ```
  (`repaired_replicas` is the deduplicated sorted list of all repaired node IDs across all keys.)

---

### 4.4 `batch_write` (Atomic Cross-Shard 2PC + Crash-Point Injection)
- **Input**:
  ```json
  {
    "op": "batch_write",
    "tx_id": "optional-string",
    "writes": [
      {"action": "put", "key": "k0", "value": "v0"},
      {"action": "delete", "key": "k1"}
    ],
    "epoch": 1,
    "epochs": {"0": 1, "1": 2},
    "crash_point": "optional-crash-point",
    "crash_target": "optional-node-id"
  }
  ```
  - `tx_id`: optional non-empty `str` (defaults to `f"tx-{index}"`).
  - `writes`: required non-empty list of `{"action": "put", "key": str, "value": Any}` or `{"action": "delete", "key": str}`. Duplicate keys within the same batch collapse via **last-write-wins** (single version increment).
  - `epoch` / `epochs`: optional fencing epochs (`epochs[str(shard)]` overrides `epoch` for that shard; if omitted, uses `max_promised` on reachable replicas of that shard).
  - `crash_point`: optional, one of:
    - `"mid_prepare"`
    - `"torn_wal_prepare"`
    - `"after_prepare_before_decision"`
    - `"torn_wal_decision"`
    - `"after_decision_before_apply"`
    - `"mid_apply"`
    - `"participant_crash_after_prepare"`
  - `crash_target`: optional replica node ID (cannot be `"coord"`; must belong to a participating shard in `writes` and currently be reachable from `"coord"`, else `INVALID_ARG`).
- **Deterministic 2PC Protocol**:
  1. Require `"coord"` alive (`COORDINATOR_DOWN`) and `tx_id` unused (`DUPLICATE_TX`).
  2. Group deduplicated writes by `shard_id`; process shards in **ascending `shard_id`** order and keys within each shard in **ascending lexicographical** order.
  3. **Phase 1 (`PREPARE`)** for each shard `s`:
     - Check epoch fencing (`STALE_EPOCH` / `INVALID_EPOCH`), quorum (`QUORUM_UNAVAILABLE`), and per-key prepared lock conflicts (`TX_CONFLICT`).
     - If any check fails: if at least one earlier shard was already prepared, persist `DECISION=ABORT` on `CoordWAL` and send `ABORT` (persisting `ABORT` WAL and releasing locks) to all reachable replicas of already-prepared shards; return `ok=false` with that error code.
     - Compute `version = max_committed_version_on_reachable(k) + 1` for each key `k` on shard `s`.
     - **Crash point `"torn_wal_prepare"`**:
       - If `crash_target` is set and belongs to shard `s`: append `PREPARE` to all reachable replicas of `s`, truncate the last `5` bytes of `crash_target`'s WAL (leaving a torn frame; other reachable replicas keep intact `PREPARE`), then crash both `crash_target` and `"coord"`. Return `error="CRASHED"`, `crash_point="torn_wal_prepare"`, `crashed_nodes=sorted([crash_target, "coord"])`.
       - If `crash_target` is omitted and `s` is the last participating shard: append `PREPARE` and truncate the last `5` bytes on all reachable replicas of `s`, then crash all of those replicas and `"coord"`. Return `error="CRASHED"`, `crash_point="torn_wal_prepare"`, `crashed_nodes=sorted(reachable_ids + ["coord"])`.
     - **Crash point `"mid_prepare"`**:
       - If `len(shards) == 1`: persist `PREPARE` on the first `max(1, len(reachable) // 2)` replicas of `shards[0]`, then crash `"coord"`. Return `error="CRASHED"`, `crash_point="mid_prepare"`, `crashed_nodes=["coord"]`.
       - If `len(shards) >= 2`: after persisting `PREPARE` on the first `len(shards) // 2` shards, crash `"coord"`. Return `error="CRASHED"`, `crash_point="mid_prepare"`, `crashed_nodes=["coord"]`.
     - Normally: append durable `PREPARE` WAL frame and acquire `prepared[tx_id]` lock on all reachable replicas of `s`.
  4. **Post-Prepare / Coordinator Decision**:
     - **Crash point `"participant_crash_after_prepare"`**: crash `target = crash_target` (or last prepared replica of `shards[-1]` if omitted), keeping its durable `PREPARE` WAL intact. Coordinator STILL proceeds to commit!
     - **Crash point `"after_prepare_before_decision"`**: crash `"coord"` before writing `DECISION=COMMIT`. Return `error="CRASHED"`, `crash_point="after_prepare_before_decision"`, `crashed_nodes=["coord"]`.
     - **Crash point `"torn_wal_decision"`**: append `DECISION=COMMIT` to `CoordWAL`, truncate the last `5` bytes, then crash `"coord"`. Return `error="CRASHED"`, `crash_point="torn_wal_decision"`, `crashed_nodes=["coord"]`.
     - Otherwise: assign `commit_seq = coord.next_commit_seq`, durably append `DECISION=COMMIT` (including per-shard `epoch` and exact target `version`s) to `CoordWAL`, and advance `coord.commit_seq` / `coord.next_commit_seq`.
     - **Crash point `"after_decision_before_apply"`**: crash `"coord"` before Phase 2 apply. Return `error="CRASHED"`, `crash_point="after_decision_before_apply"`, `crashed_nodes=["coord"]`.
  5. **Phase 2 (`APPLY` & `TX_COMPLETE`)**:
     - **Crash point `"mid_apply"`**:
       - If `len(shards) >= 2`: apply `COMMIT` to all reachable prepared replicas of the first `len(shards) // 2` shards, then crash `"coord"` before remaining shards. Return `error="CRASHED"`, `crash_point="mid_apply"`, `crashed_nodes=["coord"]`.
       - If `len(shards) == 1`: apply `COMMIT` to the first `max(1, len(targets) // 2)` reachable prepared replicas of `shards[0]`, then crash `"coord"`. Return `error="CRASHED"`, `crash_point="mid_apply"`, `crashed_nodes=["coord"]`.
     - Normally: for each shard `s`, apply `COMMIT` (idempotently installing entries, persisting `COMMIT` WAL, releasing `prepared[tx_id]` lock) on all reachable prepared replicas. If every participating shard achieved `>= quorum` applied replicas, append `TX_COMPLETE` to `CoordWAL`.
- **Success output**:
  ```json
  {
    "index": 3,
    "op": "batch_write",
    "ok": true,
    "tx_id": "tx-3",
    "commit_seq": 2,
    "shards": [0, 1],
    "applied": [
      {"key": "k0", "shard": 0, "action": "put", "version": 1, "epoch": 1},
      {"key": "k1", "shard": 1, "action": "delete", "version": 1, "epoch": 1}
    ]
  }
  ```
  (`applied` ordered by `(shard, key)`. When `participant_crash_after_prepare` crashed a node, also include `"crashed_nodes": [target_node_id]`.)

---

### 4.5 Explicit Stepped 2PC: `prepare_tx`, `commit_tx`, `abort_tx`
- **`prepare_tx`**: `{"op": "prepare_tx", "tx_id": str, "writes": [...], "epoch"?: int, "epochs"?: dict}`
  - Runs Phase 1 (`PREPARE`) across all participating shards and stores the prepared plan in coordinator's volatile `active_prepared` map (lost if `"coord"` crashes!).
  - Success output: `{"index": idx, "op": "prepare_tx", "ok": true, "tx_id": tx_id, "shards": [...], "locked_keys": [...]}` (`locked_keys` sorted).
- **`commit_tx`**: `{"op": "commit_tx", "tx_id": str, "crash_point"?: str}`
  - Valid `crash_point` values: `"torn_wal_decision"`, `"after_decision_before_apply"`, `"mid_apply"`.
  - If `"coord"` crashed -> `COORDINATOR_DOWN`. If `tx_id` not in `active_prepared`: returns `TX_ALREADY_COMMITTED`, `TX_ALREADY_ABORTED`, or `TX_NOT_FOUND`.
  - Runs Coordinator Decision + Phase 2 (`APPLY`). Output format matches `batch_write` (with `"op": "commit_tx"`).
- **`abort_tx`**: `{"op": "abort_tx", "tx_id": str}`
  - Same status checks as `commit_tx`.
  - Removes `tx_id` from `active_prepared`, persists `DECISION=ABORT` on `CoordWAL`, and sends `ABORT` to all reachable replicas of participating shards (releasing locks).
  - Success output: `{"index": idx, "op": "abort_tx", "ok": true, "tx_id": tx_id, "shards": [...], "released_keys": [...]}` (`released_keys` sorted).

---

### 4.6 Fault Injection, Recovery, Partitioning, Leader Election & Inspection

- **`crash`**: `{"op": "crash", "nodes": list[str]}`
  - Marks each listed node as `crashed = True` and wipes all volatile in-memory state (`store`, `prepared`, `promised_epoch`, coordinator `decisions`/`active_prepared`/`commit_seq`), retaining ONLY its persistent `VirtualDiskWAL`.
  - Output: `{"index": idx, "op": "crash", "ok": true, "crashed_nodes": sorted_unique_nodes}`.

- **`corrupt_wal`**: `{"op": "corrupt_wal", "node": str, "mode"?: "truncate_tail" | "flip_byte", "bytes"?: int}`
  - `mode="truncate_tail"` (default; default `bytes=4`): truncates the last `bytes` bytes of the node's WAL.
  - `mode="flip_byte"` (default `bytes=1`): flips (`^= 0xFF`) the byte at `len(raw) - bytes`, invalidating CRC32 without changing frame length.
  - Output: `{"index": idx, "op": "corrupt_wal", "ok": true, "node": node, "mode": mode, "corrupted": bool}` (`corrupted` is `true` iff WAL was non-empty before corruption).

- **`recover`**: `{"op": "recover", "nodes"?: list[str]}`
  - If `nodes` is omitted/`None`, selects all currently crashed nodes; otherwise considers only the listed valid nodes.
  - **Step 1 (WAL Replay)**: For each selected node that is currently `crashed` (restarting `"coord"` first, then replicas in sorted order): mark alive, validate & truncate torn/corrupted WAL tail via CRC32 (`torn_records_discarded += 1` per node with corruption), and replay valid frames in order. Already-alive nodes are NOT wiped (preserving live coordinator `active_prepared`).
  - **Step 2 (2PC Resolution, when `"coord"` is alive)**:
    1. **Roll-forward uncompleted `COMMIT` decisions** (ordered by ascending `commit_seq`): for every `tx_id` with `DECISION=COMMIT` not yet in `completed`, push `COMMIT` idempotently to every reachable live replica of every shard in that transaction. Add `tx_id` to `rolled_forward` whenever any replica applies a new version or clears its `prepared[tx_id]` lock. If every participating shard has `>= quorum` reachable live replicas holding all committed versions of `tx_id`, append `TX_COMPLETE` to `CoordWAL`.
    2. **Resolve remaining in-doubt `PREPARE` locks** on all reachable live replicas (ordered by shard then replica):
       - If coordinator `decisions[tx_id]` is `"COMMIT"`: apply idempotently, append replica `COMMIT` WAL, release lock, add `tx_id` to `rolled_forward`.
       - Else if coordinator `decisions[tx_id]` is `"ABORT"`: append replica `ABORT` WAL, release lock, add `tx_id` to `rolled_back`.
       - Else if `tx_id` is NOT in coordinator `active_prepared` (**Presumed Abort**): persist `DECISION=ABORT` to `CoordWAL`, append replica `ABORT` WAL, release lock, add `tx_id` to `rolled_back`.
       - Else (`tx_id` IS in live `active_prepared`): preserve the prepared lock (coordinator did not crash).
  - Output:
    ```json
    {"index": idx, "op": "recover", "ok": true, "recovered_nodes": [...], "torn_records_discarded": 0, "rolled_forward": [...], "rolled_back": [...]}
    ```
    (All lists deduplicated and sorted lexicographically.)

- **`partition`**: `{"op": "partition", "isolated": list[str]}` OR `{"op": "partition", "groups": list[list[str]]}`
  - Exactly one of `"isolated"` or `"groups"` must be supplied (non-empty, valid node IDs, no duplicate node across `"groups"`).
  - Declaratively replaces the partition map:
    - `"isolated"`: isolated nodes get group `1`; all other nodes get group `0`.
    - `"groups"`: nodes in `groups[i]` get group `i`; any unlisted node gets group `0`.
  - Output: `{"index": idx, "op": "partition", "ok": true, "groups": canonical_groups}` (non-empty sorted node lists, sorted by each group's first node ID).

- **`heal`**: `{"op": "heal"}`
  - Resets all nodes to partition group `0`.
  - Output: `{"index": idx, "op": "heal", "ok": true}`.

- **`elect_leader`**: `{"op": "elect_leader", "shard": int, "replica": int, "epoch"?: int}`
  - Candidate `cand = f"s{shard}-r{replica}"`. If crashed -> `NODE_DOWN`.
  - Find `reachable` live replicas of `shard` from `cand`. If `len(reachable) < quorum` -> `QUORUM_UNAVAILABLE`.
  - Let `max_promised = max(r.promised_epoch for r in reachable)`.
    - If explicit `epoch` supplied: must be `> max_promised`, else `STALE_EPOCH`.
    - Else: `new_epoch = max_promised + 1`.
  - Persist `EPOCH` WAL frame and set `promised_epoch = new_epoch` on all `r in reachable`.
  - Synchronize committed version history across `reachable`: for every key present on any `r in reachable`, persist `REPAIR` WAL frames and install any missing `(epoch, version)` entries onto lagging members of `reachable`.
  - Update `shard.epoch = new_epoch` and `shard.leader = replica` (if `new_epoch > shard.epoch`).
  - Output: `{"index": idx, "op": "elect_leader", "ok": true, "shard": shard, "leader": replica, "epoch": new_epoch, "quorum_replicas": [...]}`.

- **`inspect_replica`**: `{"op": "inspect_replica", "shard": int, "replica": int}`
  - If crashed: `{"index": idx, "op": "inspect_replica", "ok": true, "node": nid, "crashed": true, "promised_epoch": null, "active_locks": [], "keys": {}}`.
  - If alive: returns `promised_epoch`, sorted unique `active_locks` from `rep.prepared`, and `keys` mapping each key in `rep.store` to its highest `(epoch, version)` entry: `{"value": ..., "tombstone": bool, "version": int, "epoch": int, "commit_seq": int}`.

---

## 5. Final State Schema (`output["final_state"]`)

```json
{
  "commit_seq": 4,
  "shards": {
    "0": {
      "epoch": 2,
      "leader": 1,
      "active_locks": [],
      "committed_keys": {
        "k0": {"value": "v2", "version": 2, "epoch": 2, "commit_seq": 4}
      }
    }
  }
}
```
- `"commit_seq"`: `coord.commit_seq` if `"coord"` is alive, else `null`.
- For each shard `"0" .. str(num_shards - 1)`:
  - `"epoch"`: shard's current leader epoch.
  - `"leader"`: shard's current leader replica index.
  - `"active_locks"`: sorted unique list of keys currently locked in `prepared` across all non-crashed replicas of that shard.
  - `"committed_keys"`: across all non-crashed replicas of that shard, select the highest `(epoch, version)` entry per key and emit all entries with `tombstone == false` (sorted by key).
