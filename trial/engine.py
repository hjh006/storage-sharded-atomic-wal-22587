from __future__ import annotations

"""Sharded Replicated Key-Value Storage Engine.

Implements:
1. Atomic Cross-Shard Batch Writes & Stepped 2PC over Durable Framed CRC32 WAL
2. Crash-Point Injection, Torn/Corrupted WAL Recovery & Idempotent Replay
3. Multi-Replica Quorum Writes/Reads, Versioned Tombstones & Read-Repair
4. Network Partitions, Leader Election & Epoch Fencing (Split-Brain Protection)
5. Snapshot Isolation (`snapshot_seq`), `batch_get`, & Prepared Lock Conflict Handling
"""

import copy
from dataclasses import dataclass, field
import json
import struct
import sys
from typing import Any, Dict, List, Optional, Set, Tuple
import zlib

WAL_MAGIC = b"WAL1"
WAL_HEADER_FMT = ">4sII"
WAL_HEADER_SIZE = struct.calcsize(WAL_HEADER_FMT)

BATCH_CRASH_POINTS = frozenset({
    "mid_prepare",
    "torn_wal_prepare",
    "after_prepare_before_decision",
    "torn_wal_decision",
    "after_decision_before_apply",
    "mid_apply",
    "participant_crash_after_prepare",
})

COMMIT_CRASH_POINTS = frozenset({
    "torn_wal_decision",
    "after_decision_before_apply",
    "mid_apply",
})


def route_key(
    key: str,
    num_shards: int,
    key_shards: Optional[Dict[str, int]] = None,
) -> int:
    """Deterministically map a key to a shard index in [0, num_shards - 1]."""
    if key_shards and key in key_shards:
        return int(key_shards[key]) % num_shards
    return (zlib.crc32(key.encode("utf-8")) & 0xFFFFFFFF) % num_shards


def _is_valid_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_nonempty_str(val: Any) -> bool:
    return isinstance(val, str) and len(val) > 0


def _is_canonical_nonneg_int_str(val: Any) -> bool:
    return isinstance(val, str) and val.isdigit() and val == str(int(val))


@dataclass
class VersionEntry:
    epoch: int
    version: int
    commit_seq: int
    value: Any
    tombstone: bool = False


@dataclass
class VirtualDiskWAL:
    """Simulated byte-addressable persistent Write-Ahead Log with CRC32 framing."""

    raw: bytearray = field(default_factory=bytearray)

    def append_record(self, record: Dict[str, Any]) -> int:
        payload = json.dumps(record, sort_keys=True, separators=(",", ":")).encode("utf-8")
        crc = zlib.crc32(payload) & 0xFFFFFFFF
        header = struct.pack(WAL_HEADER_FMT, WAL_MAGIC, len(payload), crc)
        self.raw.extend(header)
        self.raw.extend(payload)
        return len(header) + len(payload)

    def truncate_tail(self, num_bytes: int) -> None:
        if num_bytes <= 0:
            return
        if num_bytes >= len(self.raw):
            self.raw.clear()
        else:
            del self.raw[-num_bytes:]

    def corrupt_tail_byte(self, offset_from_end: int = 1) -> None:
        if not self.raw:
            return
        idx = max(0, len(self.raw) - max(1, offset_from_end))
        self.raw[idx] ^= 0xFF

    def recover_records(self) -> Tuple[List[Dict[str, Any]], int]:
        """Validate framed WAL records from offset 0, truncating at first corruption.

        Returns `(valid_records, torn_records_discarded)` where
        `torn_records_discarded` is `1` if a torn/corrupted tail was truncated,
        else `0`. Calling this a second time without further corruption returns
        `torn_records_discarded == 0`.
        """
        records: List[Dict[str, Any]] = []
        torn_discarded = 0
        offset = 0
        raw_len = len(self.raw)
        while offset < raw_len:
            if raw_len - offset < WAL_HEADER_SIZE:
                del self.raw[offset:]
                torn_discarded = 1
                break
            magic, length, stored_crc = struct.unpack(
                WAL_HEADER_FMT,
                bytes(self.raw[offset : offset + WAL_HEADER_SIZE]),
            )
            payload_start = offset + WAL_HEADER_SIZE
            payload_end = payload_start + length
            if magic != WAL_MAGIC or payload_end > raw_len:
                del self.raw[offset:]
                torn_discarded = 1
                break
            payload = bytes(self.raw[payload_start:payload_end])
            actual_crc = zlib.crc32(payload) & 0xFFFFFFFF
            if actual_crc != stored_crc:
                del self.raw[offset:]
                torn_discarded = 1
                break
            try:
                decoded = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                del self.raw[offset:]
                torn_discarded = 1
                break
            if not isinstance(decoded, dict):
                del self.raw[offset:]
                torn_discarded = 1
                break
            records.append(decoded)
            offset = payload_end
        return records, torn_discarded


@dataclass
class ReplicaState:
    shard: int
    replica: int
    node_id: str
    wal: VirtualDiskWAL = field(default_factory=VirtualDiskWAL)
    crashed: bool = False
    promised_epoch: int = 1
    # Maps key -> {(epoch, version): VersionEntry}
    store: Dict[str, Dict[Tuple[int, int], VersionEntry]] = field(default_factory=dict)
    key_versions: Dict[str, int] = field(default_factory=dict)
    # Maps tx_id -> {"epoch": int, "writes": List[dict]}
    prepared: Dict[str, Dict[str, Any]] = field(default_factory=dict)


@dataclass
class ShardState:
    shard_id: int
    epoch: int = 1
    leader: int = 0
    replicas: List[ReplicaState] = field(default_factory=list)


@dataclass
class CoordinatorState:
    node_id: str = "coord"
    wal: VirtualDiskWAL = field(default_factory=VirtualDiskWAL)
    crashed: bool = False
    commit_seq: int = 0
    next_commit_seq: int = 1
    decisions: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    completed: Set[str] = field(default_factory=set)
    # Volatile in-memory state lost when coordinator crashes.
    active_prepared: Dict[str, Dict[str, Any]] = field(default_factory=dict)


class StorageCluster:
    """Deterministic simulated sharded replicated KV storage engine."""

    def __init__(
        self,
        num_shards: int = 4,
        replication_factor: int = 3,
        key_shards: Optional[Dict[str, int]] = None,
    ) -> None:
        if not _is_valid_int(num_shards) or num_shards < 1:
            raise ValueError("num_shards must be a positive integer")
        if not _is_valid_int(replication_factor) or replication_factor < 1:
            raise ValueError("replication_factor must be a positive integer")

        self.num_shards = num_shards
        self.replication_factor = replication_factor
        self.quorum = replication_factor // 2 + 1
        self.key_shards: Dict[str, int] = {}
        if key_shards:
            for k, s in key_shards.items():
                if not isinstance(k, str) or not _is_valid_int(s) or not (0 <= s < num_shards):
                    raise ValueError(f"Invalid key_shards mapping for {k!r}: {s!r}")
                self.key_shards[k] = s

        self.coord = CoordinatorState()
        self.shards: List[ShardState] = []
        self.partitions: Dict[str, int] = {"coord": 0}
        self._replicas_by_id: Dict[str, ReplicaState] = {}
        self._valid_nodes: Set[str] = {"coord"}

        for s in range(num_shards):
            reps: List[ReplicaState] = []
            for r in range(replication_factor):
                nid = f"s{s}-r{r}"
                rep = ReplicaState(shard=s, replica=r, node_id=nid)
                reps.append(rep)
                self.partitions[nid] = 0
                self._replicas_by_id[nid] = rep
                self._valid_nodes.add(nid)
            self.shards.append(ShardState(shard_id=s, epoch=1, leader=0, replicas=reps))

    # ------------------------------------------------------------------
    # Low-level helpers
    # ------------------------------------------------------------------

    def _route(self, key: str) -> int:
        return route_key(key, self.num_shards, self.key_shards)

    def _is_crashed(self, node_id: str) -> bool:
        if node_id == "coord":
            return self.coord.crashed
        return self._replicas_by_id[node_id].crashed

    def _can_communicate(self, node_a: str, node_b: str) -> bool:
        return (
            not self._is_crashed(node_a)
            and not self._is_crashed(node_b)
            and self.partitions[node_a] == self.partitions[node_b]
        )

    def _reachable_replicas(self, shard_id: int, sender: str) -> List[ReplicaState]:
        if self._is_crashed(sender):
            return []
        sender_group = self.partitions[sender]
        return [
            r
            for r in self.shards[shard_id].replicas
            if not r.crashed and self.partitions[r.node_id] == sender_group
        ]

    @staticmethod
    def _max_key_version(rep: ReplicaState, key: str) -> int:
        versions = rep.store.get(key)
        if not versions:
            return 0
        return max(ver for (_ep, ver) in versions)

    @staticmethod
    def _install_entry(rep: ReplicaState, key: str, entry: VersionEntry) -> None:
        key_map = rep.store.setdefault(key, {})
        key_map[(entry.epoch, entry.version)] = VersionEntry(
            epoch=entry.epoch,
            version=entry.version,
            commit_seq=entry.commit_seq,
            value=copy.deepcopy(entry.value),
            tombstone=entry.tombstone,
        )
        prev = rep.key_versions.get(key, 0)
        if entry.version > prev:
            rep.key_versions[key] = entry.version

    @staticmethod
    def _collect_union(
        replicas: List[ReplicaState], key: str
    ) -> Dict[Tuple[int, int], VersionEntry]:
        union: Dict[Tuple[int, int], VersionEntry] = {}
        for r in replicas:
            key_map = r.store.get(key)
            if not key_map:
                continue
            for ev, entry in key_map.items():
                if ev not in union:
                    union[ev] = entry
        return union

    @staticmethod
    def _select_winner(
        union: Dict[Tuple[int, int], VersionEntry],
        snapshot_seq: Optional[int] = None,
    ) -> Optional[VersionEntry]:
        if not union:
            return None
        if snapshot_seq is None:
            return union[max(union.keys())]
        eligible = [e for e in union.values() if e.commit_seq <= snapshot_seq]
        if not eligible:
            return None
        return max(eligible, key=lambda e: (e.epoch, e.version))

    @staticmethod
    def _replica_locked_keys(rep: ReplicaState) -> Set[str]:
        locked: Set[str] = set()
        for tx_data in rep.prepared.values():
            for w in tx_data["writes"]:
                locked.add(w["key"])
        return locked

    def _repair_key_on_replicas(
        self, replicas: List[ReplicaState], key: str, union: Dict[Tuple[int, int], VersionEntry]
    ) -> List[str]:
        if not union:
            return []
        repaired: List[str] = []
        sorted_evs = sorted(union.keys())
        for r in replicas:
            existing = r.store.get(key, {})
            missing = [ev for ev in sorted_evs if ev not in existing]
            if not missing:
                continue
            for ev in missing:
                entry = union[ev]
                r.wal.append_record({
                    "type": "REPAIR",
                    "key": key,
                    "epoch": entry.epoch,
                    "version": entry.version,
                    "commit_seq": entry.commit_seq,
                    "value": copy.deepcopy(entry.value),
                    "tombstone": entry.tombstone,
                })
                self._install_entry(r, key, entry)
            repaired.append(r.node_id)
        return repaired

    def _crash_node(self, node_id: str) -> None:
        if node_id == "coord":
            self.coord.crashed = True
            self.coord.commit_seq = 0
            self.coord.next_commit_seq = 1
            self.coord.decisions.clear()
            self.coord.completed.clear()
            self.coord.active_prepared.clear()
        else:
            rep = self._replicas_by_id[node_id]
            rep.crashed = True
            rep.promised_epoch = 0
            rep.store.clear()
            rep.key_versions.clear()
            rep.prepared.clear()

    def _recover_coord(self) -> int:
        self.coord.crashed = False
        self.coord.commit_seq = 0
        self.coord.next_commit_seq = 1
        self.coord.decisions.clear()
        self.coord.completed.clear()
        self.coord.active_prepared.clear()

        records, torn = self.coord.wal.recover_records()
        for rec in records:
            rtype = rec.get("type")
            if rtype == "DECISION":
                tx_id = rec["tx_id"]
                self.coord.decisions[tx_id] = copy.deepcopy(rec)
                if rec.get("decision") == "COMMIT":
                    cseq = rec["commit_seq"]
                    if cseq > self.coord.commit_seq:
                        self.coord.commit_seq = cseq
                    if cseq + 1 > self.coord.next_commit_seq:
                        self.coord.next_commit_seq = cseq + 1
            elif rtype == "TX_COMPLETE":
                self.coord.completed.add(rec["tx_id"])
        return torn

    def _recover_replica(self, rep: ReplicaState) -> int:
        rep.crashed = False
        rep.promised_epoch = 1
        rep.store.clear()
        rep.key_versions.clear()
        rep.prepared.clear()

        records, torn = rep.wal.recover_records()
        for rec in records:
            rtype = rec.get("type")
            if rtype == "EPOCH":
                epoch = rec["epoch"]
                if epoch > rep.promised_epoch:
                    rep.promised_epoch = epoch
            elif rtype == "PREPARE":
                rep.prepared[rec["tx_id"]] = {
                    "epoch": rec["epoch"],
                    "writes": copy.deepcopy(rec["writes"]),
                }
            elif rtype == "COMMIT":
                epoch = rec["epoch"]
                cseq = rec["commit_seq"]
                for w in rec["writes"]:
                    self._install_entry(
                        rep,
                        w["key"],
                        VersionEntry(
                            epoch=epoch,
                            version=w["version"],
                            commit_seq=cseq,
                            value=copy.deepcopy(w["value"]),
                            tombstone=bool(w["tombstone"]),
                        ),
                    )
                rep.prepared.pop(rec["tx_id"], None)
            elif rtype == "ABORT":
                rep.prepared.pop(rec["tx_id"], None)
            elif rtype == "REPAIR":
                self._install_entry(
                    rep,
                    rec["key"],
                    VersionEntry(
                        epoch=rec["epoch"],
                        version=rec["version"],
                        commit_seq=rec["commit_seq"],
                        value=copy.deepcopy(rec["value"]),
                        tombstone=bool(rec["tombstone"]),
                    ),
                )
        return torn

    @staticmethod
    def _apply_prepare(
        rep: ReplicaState,
        tx_id: str,
        epoch: int,
        writes: List[Dict[str, Any]],
        in_memory: bool = True,
    ) -> None:
        cloned = copy.deepcopy(writes)
        rep.wal.append_record({
            "type": "PREPARE",
            "tx_id": tx_id,
            "epoch": epoch,
            "writes": cloned,
        })
        if in_memory:
            rep.prepared[tx_id] = {"epoch": epoch, "writes": copy.deepcopy(cloned)}

    def _apply_commit_on_replica(
        self,
        rep: ReplicaState,
        tx_id: str,
        epoch: int,
        commit_seq: int,
        writes: List[Dict[str, Any]],
    ) -> None:
        cloned = copy.deepcopy(writes)
        rep.wal.append_record({
            "type": "COMMIT",
            "tx_id": tx_id,
            "epoch": epoch,
            "commit_seq": commit_seq,
            "writes": cloned,
        })
        for w in cloned:
            self._install_entry(
                rep,
                w["key"],
                VersionEntry(
                    epoch=epoch,
                    version=w["version"],
                    commit_seq=commit_seq,
                    value=copy.deepcopy(w["value"]),
                    tombstone=bool(w["tombstone"]),
                ),
            )
        rep.prepared.pop(tx_id, None)

    @staticmethod
    def _apply_abort_on_replica(rep: ReplicaState, tx_id: str) -> None:
        rep.wal.append_record({"type": "ABORT", "tx_id": tx_id})
        rep.prepared.pop(tx_id, None)

    def _persist_abort_decision(
        self, tx_id: str, shard_ids: List[int], release_replicas: bool = True
    ) -> None:
        if tx_id not in self.coord.decisions:
            rec = {
                "type": "DECISION",
                "tx_id": tx_id,
                "decision": "ABORT",
                "shards": list(shard_ids),
            }
            self.coord.wal.append_record(rec)
            self.coord.decisions[tx_id] = rec
        if release_replicas:
            for s in shard_ids:
                for r in self._reachable_replicas(s, "coord"):
                    if tx_id in r.prepared:
                        self._apply_abort_on_replica(r, tx_id)

    def _replica_has_all_tx_writes(self, rep: ReplicaState, shard_plan: Dict[str, Any]) -> bool:
        epoch = shard_plan["epoch"]
        for w in shard_plan["writes"]:
            key_map = rep.store.get(w["key"])
            if not key_map or (epoch, w["version"]) not in key_map:
                return False
        return True

    def _shard_has_quorum_for_tx(self, shard_id: int, shard_plan: Dict[str, Any]) -> bool:
        count = sum(
            1
            for r in self._reachable_replicas(shard_id, "coord")
            if self._replica_has_all_tx_writes(r, shard_plan)
        )
        return count >= self.quorum

    def _validate_writes_and_epochs(
        self,
        op_spec: Dict[str, Any],
    ) -> Optional[Tuple[Dict[int, List[Dict[str, Any]]], Optional[int], Dict[int, int]]]:
        writes = op_spec.get("writes")
        if not isinstance(writes, list) or not writes:
            return None
        dedup: Dict[str, Dict[str, Any]] = {}
        for item in writes:
            if not isinstance(item, dict):
                return None
            action = item.get("action")
            key = item.get("key")
            if action not in ("put", "delete") or not _is_nonempty_str(key):
                return None
            if action == "put":
                if "value" not in item:
                    return None
                dedup[key] = {
                    "action": "put",
                    "key": key,
                    "value": copy.deepcopy(item["value"]),
                }
            else:
                dedup[key] = {"action": "delete", "key": key, "value": None}

        explicit_global_epoch: Optional[int] = None
        if op_spec.get("epoch") is not None:
            e = op_spec["epoch"]
            if not _is_valid_int(e) or e < 1:
                return None
            explicit_global_epoch = e

        shard_epochs: Dict[int, int] = {}
        if op_spec.get("epochs") is not None:
            epochs_raw = op_spec["epochs"]
            if not isinstance(epochs_raw, dict):
                return None
            for sk, ev in epochs_raw.items():
                if not _is_canonical_nonneg_int_str(sk):
                    return None
                sid = int(sk)
                if not (0 <= sid < self.num_shards) or not _is_valid_int(ev) or ev < 1:
                    return None
                shard_epochs[sid] = ev

        grouped: Dict[int, List[Dict[str, Any]]] = {}
        for key in sorted(dedup.keys()):
            sid = self._route(key)
            grouped.setdefault(sid, []).append(dedup[key])
        return grouped, explicit_global_epoch, shard_epochs

    def _read_key(
        self,
        key: str,
        sender: str,
        snapshot_seq: Optional[int],
        read_repair: bool,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        shard_id = self._route(key)
        reachable = self._reachable_replicas(shard_id, sender)
        if len(reachable) < self.quorum:
            return None, "QUORUM_UNAVAILABLE"

        union = self._collect_union(reachable, key)
        repaired: List[str] = []
        if read_repair and union:
            repaired = self._repair_key_on_replicas(reachable, key, union)

        winner = self._select_winner(union, snapshot_seq=snapshot_seq)
        if winner is None or winner.tombstone:
            return {
                "key": key,
                "shard": shard_id,
                "found": False,
                "value": None,
                "version": None,
                "epoch": None,
                "commit_seq": None,
                "repaired_replicas": repaired,
            }, None
        return {
            "key": key,
            "shard": shard_id,
            "found": True,
            "value": copy.deepcopy(winner.value),
            "version": winner.version,
            "epoch": winner.epoch,
            "commit_seq": winner.commit_seq,
            "repaired_replicas": repaired,
        }, None

    # ------------------------------------------------------------------
    # Dispatch
    # ------------------------------------------------------------------

    def execute(self, index: int, op_spec: Any) -> Dict[str, Any]:
        if not isinstance(op_spec, dict):
            return {"index": index, "op": str(op_spec), "ok": False, "error": "INVALID_ARG"}
        op = op_spec.get("op")
        if not isinstance(op, str):
            return {"index": index, "op": str(op), "ok": False, "error": "INVALID_ARG"}

        handlers = {
            "put": self._op_put,
            "delete": self._op_delete,
            "get": self._op_get,
            "batch_get": self._op_batch_get,
            "batch_write": self._op_batch_write,
            "prepare_tx": self._op_prepare_tx,
            "commit_tx": self._op_commit_tx,
            "abort_tx": self._op_abort_tx,
            "crash": self._op_crash,
            "corrupt_wal": self._op_corrupt_wal,
            "recover": self._op_recover,
            "partition": self._op_partition,
            "heal": self._op_heal,
            "elect_leader": self._op_elect_leader,
            "inspect_replica": self._op_inspect_replica,
        }
        handler = handlers.get(op)
        if handler is None:
            return {"index": index, "op": op, "ok": False, "error": "UNKNOWN_OP"}
        return handler(index, op_spec)

    # ------------------------------------------------------------------
    # Single-shard replicated operations
    # ------------------------------------------------------------------

    def _op_put(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        return self._op_single_write(index, op_spec, "put")

    def _op_delete(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        return self._op_single_write(index, op_spec, "delete")

    def _op_single_write(self, index: int, op_spec: Dict[str, Any], op: str) -> Dict[str, Any]:
        key = op_spec.get("key")
        if not _is_nonempty_str(key):
            return {"index": index, "op": op, "ok": False, "error": "INVALID_ARG"}
        if op == "put" and "value" not in op_spec:
            return {"index": index, "op": op, "ok": False, "error": "INVALID_ARG"}

        explicit_epoch: Optional[int] = None
        if op_spec.get("epoch") is not None:
            ep = op_spec["epoch"]
            if not _is_valid_int(ep) or ep < 1:
                return {"index": index, "op": op, "ok": False, "error": "INVALID_ARG"}
            explicit_epoch = ep

        via_replica: Optional[int] = None
        if op_spec.get("via_replica") is not None:
            vr = op_spec["via_replica"]
            if not _is_valid_int(vr) or not (0 <= vr < self.replication_factor):
                return {"index": index, "op": op, "ok": False, "error": "INVALID_ARG"}
            via_replica = vr

        if op_spec.get("tx_id") is not None:
            tx_id = op_spec["tx_id"]
            if not _is_nonempty_str(tx_id):
                return {"index": index, "op": op, "ok": False, "error": "INVALID_ARG"}
        else:
            tx_id = f"tx-{index}"

        shard_id = self._route(key)
        shard = self.shards[shard_id]

        def fail(code: str) -> Dict[str, Any]:
            return {
                "index": index,
                "op": op,
                "ok": False,
                "key": key,
                "shard": shard_id,
                "error": code,
            }

        # 1. Sender check
        if via_replica is None:
            sender = "coord"
            if self.coord.crashed:
                return fail("COORDINATOR_DOWN")
        else:
            sender_rep = shard.replicas[via_replica]
            sender = sender_rep.node_id
            if sender_rep.crashed:
                return fail("NODE_DOWN")

        # 2. Reachable live replicas
        reachable = self._reachable_replicas(shard_id, sender)
        max_promised = max((r.promised_epoch for r in reachable), default=0)

        # 3. Effective write_epoch
        if explicit_epoch is not None:
            write_epoch = explicit_epoch
        elif via_replica is not None:
            write_epoch = shard.replicas[via_replica].promised_epoch
        else:
            write_epoch = max_promised if reachable else shard.epoch

        # 4. Epoch fencing check
        if reachable and write_epoch < max_promised:
            if via_replica is not None and shard.replicas[via_replica].promised_epoch < max_promised:
                stale_rep = shard.replicas[via_replica]
                stale_rep.wal.append_record({"type": "EPOCH", "epoch": max_promised})
                stale_rep.promised_epoch = max_promised
            return fail("STALE_EPOCH")
        if explicit_epoch is not None and reachable and write_epoch > max_promised:
            return fail("INVALID_EPOCH")

        # 5. Quorum check
        if len(reachable) < self.quorum:
            return fail("QUORUM_UNAVAILABLE")

        # 6. Coordinator reachability when via_replica is set
        if via_replica is not None:
            if self.coord.crashed:
                return fail("COORDINATOR_DOWN")
            if not self._can_communicate(sender, "coord"):
                return fail("QUORUM_UNAVAILABLE")

        # 7. Duplicate tx check
        if tx_id in self.coord.decisions or tx_id in self.coord.active_prepared:
            return fail("DUPLICATE_TX")

        # 8. Lock conflict check
        for r in reachable:
            if key in self._replica_locked_keys(r):
                return fail("TX_CONFLICT")

        # 9. Durable write
        new_version = max((self._max_key_version(r, key) for r in reachable), default=0) + 1
        existed = False
        if op == "delete":
            union = self._collect_union(reachable, key)
            winner = self._select_winner(union, snapshot_seq=None)
            existed = winner is not None and not winner.tombstone
            write_val: Any = None
            tombstone = True
        else:
            write_val = copy.deepcopy(op_spec["value"])
            tombstone = False

        write_item = {
            "key": key,
            "action": op,
            "value": write_val,
            "version": new_version,
            "tombstone": tombstone,
        }

        for r in reachable:
            self._apply_prepare(r, tx_id, write_epoch, [write_item])

        cseq = self.coord.next_commit_seq
        self.coord.commit_seq = cseq
        self.coord.next_commit_seq = cseq + 1
        decision_rec = {
            "type": "DECISION",
            "tx_id": tx_id,
            "decision": "COMMIT",
            "commit_seq": cseq,
            "shards": {
                str(shard_id): {
                    "epoch": write_epoch,
                    "writes": [copy.deepcopy(write_item)],
                }
            },
        }
        self.coord.wal.append_record(decision_rec)
        self.coord.decisions[tx_id] = decision_rec

        for r in reachable:
            self._apply_commit_on_replica(r, tx_id, write_epoch, cseq, [write_item])

        self.coord.wal.append_record({"type": "TX_COMPLETE", "tx_id": tx_id})
        self.coord.completed.add(tx_id)

        out: Dict[str, Any] = {
            "index": index,
            "op": op,
            "ok": True,
            "key": key,
            "shard": shard_id,
            "version": new_version,
            "epoch": write_epoch,
            "commit_seq": cseq,
            "written_replicas": [r.node_id for r in reachable],
        }
        if op == "delete":
            out["existed"] = existed
        return out

    def _op_get(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        key = op_spec.get("key")
        if not _is_nonempty_str(key):
            return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}

        snapshot_seq: Optional[int] = None
        if op_spec.get("snapshot_seq") is not None:
            ss = op_spec["snapshot_seq"]
            if not _is_valid_int(ss) or ss < 0:
                return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}
            snapshot_seq = ss

        read_repair = True
        if op_spec.get("read_repair") is not None:
            rr = op_spec["read_repair"]
            if not isinstance(rr, bool):
                return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}
            read_repair = rr

        via_replica: Optional[int] = None
        if op_spec.get("via_replica") is not None:
            vr = op_spec["via_replica"]
            if not _is_valid_int(vr) or not (0 <= vr < self.replication_factor):
                return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}
            via_replica = vr

        shard_id = self._route(key)
        if via_replica is None:
            sender = "coord"
            if self.coord.crashed:
                return {
                    "index": index,
                    "op": "get",
                    "ok": False,
                    "key": key,
                    "shard": shard_id,
                    "error": "COORDINATOR_DOWN",
                }
        else:
            sender_rep = self.shards[shard_id].replicas[via_replica]
            sender = sender_rep.node_id
            if sender_rep.crashed:
                return {
                    "index": index,
                    "op": "get",
                    "ok": False,
                    "key": key,
                    "shard": shard_id,
                    "error": "NODE_DOWN",
                }

        res, err = self._read_key(key, sender, snapshot_seq, read_repair)
        if err is not None or res is None:
            return {
                "index": index,
                "op": "get",
                "ok": False,
                "key": key,
                "shard": shard_id,
                "error": err or "QUORUM_UNAVAILABLE",
            }
        return {"index": index, "op": "get", "ok": True, **res}

    def _op_batch_get(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        keys = op_spec.get("keys")
        if not isinstance(keys, list) or not keys or not all(_is_nonempty_str(k) for k in keys):
            return {"index": index, "op": "batch_get", "ok": False, "error": "INVALID_ARG"}

        snapshot_seq: Optional[int] = None
        if op_spec.get("snapshot_seq") is not None:
            ss = op_spec["snapshot_seq"]
            if not _is_valid_int(ss) or ss < 0:
                return {"index": index, "op": "batch_get", "ok": False, "error": "INVALID_ARG"}
            snapshot_seq = ss

        read_repair = True
        if op_spec.get("read_repair") is not None:
            rr = op_spec["read_repair"]
            if not isinstance(rr, bool):
                return {"index": index, "op": "batch_get", "ok": False, "error": "INVALID_ARG"}
            read_repair = rr

        if self.coord.crashed:
            return {"index": index, "op": "batch_get", "ok": False, "error": "COORDINATOR_DOWN"}

        needed_shards = sorted({self._route(k) for k in keys})
        for sid in needed_shards:
            if len(self._reachable_replicas(sid, "coord")) < self.quorum:
                return {"index": index, "op": "batch_get", "ok": False, "error": "QUORUM_UNAVAILABLE"}

        items: List[Dict[str, Any]] = []
        repaired_all: Set[str] = set()
        for key in keys:
            res, _err = self._read_key(key, "coord", snapshot_seq, read_repair)
            assert res is not None
            repaired_all.update(res["repaired_replicas"])
            items.append({
                "key": res["key"],
                "shard": res["shard"],
                "found": res["found"],
                "value": res["value"],
                "version": res["version"],
                "epoch": res["epoch"],
                "commit_seq": res["commit_seq"],
            })

        return {
            "index": index,
            "op": "batch_get",
            "ok": True,
            "items": items,
            "repaired_replicas": sorted(repaired_all),
        }

    # ------------------------------------------------------------------
    # Cross-shard 2PC operations
    # ------------------------------------------------------------------

    def _run_prepare_phase(
        self,
        index: int,
        op_name: str,
        tx_id: str,
        grouped: Dict[int, List[Dict[str, Any]]],
        explicit_global_epoch: Optional[int],
        shard_epochs: Dict[int, int],
        crash_point: Optional[str] = None,
        crash_target: Optional[str] = None,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]], Dict[int, List[str]]]:
        """Run Phase 1 PREPARE across shards.

        Returns `(plan, error_response, prepared_replica_ids_by_shard)`.
        """
        shard_ids = sorted(grouped.keys())
        plan: Dict[str, Any] = {}
        prepared_shards: List[int] = []
        prepared_reps_by_shard: Dict[int, List[str]] = {}

        for i, s in enumerate(shard_ids):
            reachable = self._reachable_replicas(s, "coord")
            max_promised = max((r.promised_epoch for r in reachable), default=0)

            if s in shard_epochs:
                explicit_epoch: Optional[int] = shard_epochs[s]
            elif explicit_global_epoch is not None:
                explicit_epoch = explicit_global_epoch
            else:
                explicit_epoch = None

            write_epoch = (
                explicit_epoch
                if explicit_epoch is not None
                else (max_promised if reachable else self.shards[s].epoch)
            )

            err_code: Optional[str] = None
            if reachable and write_epoch < max_promised:
                err_code = "STALE_EPOCH"
            elif explicit_epoch is not None and reachable and write_epoch > max_promised:
                err_code = "INVALID_EPOCH"
            elif len(reachable) < self.quorum:
                err_code = "QUORUM_UNAVAILABLE"
            else:
                for w in grouped[s]:
                    if any(w["key"] in self._replica_locked_keys(r) for r in reachable):
                        err_code = "TX_CONFLICT"
                        break

            if err_code is not None:
                if prepared_shards:
                    self._persist_abort_decision(tx_id, prepared_shards, release_replicas=True)
                return None, {
                    "index": index,
                    "op": op_name,
                    "ok": False,
                    "tx_id": tx_id,
                    "shard": s,
                    "error": err_code,
                }, prepared_reps_by_shard

            prepared_writes: List[Dict[str, Any]] = []
            for w in grouped[s]:
                ver = max((self._max_key_version(r, w["key"]) for r in reachable), default=0) + 1
                prepared_writes.append({
                    "key": w["key"],
                    "action": w["action"],
                    "value": copy.deepcopy(w["value"]),
                    "version": ver,
                    "tombstone": w["action"] == "delete",
                })

            if crash_point == "torn_wal_prepare":
                target_shard = (
                    self._replicas_by_id[crash_target].shard
                    if crash_target is not None
                    else None
                )
                if crash_target is not None and target_shard == s:
                    target_rep = self._replicas_by_id[crash_target]
                    for r in reachable:
                        self._apply_prepare(
                            r,
                            tx_id,
                            write_epoch,
                            prepared_writes,
                            in_memory=(r.node_id != crash_target),
                        )
                    target_rep.wal.truncate_tail(5)
                    self._crash_node(crash_target)
                    self._crash_node("coord")
                    return None, {
                        "index": index,
                        "op": op_name,
                        "ok": False,
                        "tx_id": tx_id,
                        "error": "CRASHED",
                        "crash_point": "torn_wal_prepare",
                        "crashed_nodes": sorted([crash_target, "coord"]),
                    }, prepared_reps_by_shard
                if crash_target is None and i == len(shard_ids) - 1:
                    crashed_ids: List[str] = ["coord"]
                    for r in reachable:
                        self._apply_prepare(r, tx_id, write_epoch, prepared_writes, in_memory=False)
                        r.wal.truncate_tail(5)
                        self._crash_node(r.node_id)
                        crashed_ids.append(r.node_id)
                    self._crash_node("coord")
                    return None, {
                        "index": index,
                        "op": op_name,
                        "ok": False,
                        "tx_id": tx_id,
                        "error": "CRASHED",
                        "crash_point": "torn_wal_prepare",
                        "crashed_nodes": sorted(crashed_ids),
                    }, prepared_reps_by_shard

            if crash_point == "mid_prepare" and len(shard_ids) == 1:
                partial_count = max(1, len(reachable) // 2)
                for r in reachable[:partial_count]:
                    self._apply_prepare(r, tx_id, write_epoch, prepared_writes)
                self._crash_node("coord")
                return None, {
                    "index": index,
                    "op": op_name,
                    "ok": False,
                    "tx_id": tx_id,
                    "error": "CRASHED",
                    "crash_point": "mid_prepare",
                    "crashed_nodes": ["coord"],
                }, prepared_reps_by_shard

            for r in reachable:
                self._apply_prepare(r, tx_id, write_epoch, prepared_writes)
            plan[str(s)] = {"epoch": write_epoch, "writes": prepared_writes}
            prepared_shards.append(s)
            prepared_reps_by_shard[s] = [r.node_id for r in reachable]

            if crash_point == "mid_prepare" and len(shard_ids) >= 2 and i + 1 == len(shard_ids) // 2:
                self._crash_node("coord")
                return None, {
                    "index": index,
                    "op": op_name,
                    "ok": False,
                    "tx_id": tx_id,
                    "error": "CRASHED",
                    "crash_point": "mid_prepare",
                    "crashed_nodes": ["coord"],
                }, prepared_reps_by_shard

        return plan, None, prepared_reps_by_shard

    def _run_decision_and_apply(
        self,
        index: int,
        op_name: str,
        tx_id: str,
        plan: Dict[str, Any],
        crash_point: Optional[str] = None,
        crashed_nodes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        if crash_point == "after_prepare_before_decision":
            self._crash_node("coord")
            return {
                "index": index,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": "after_prepare_before_decision",
                "crashed_nodes": ["coord"],
            }

        shard_ids = sorted(int(sk) for sk in plan.keys())

        if crash_point == "torn_wal_decision":
            rec = {
                "type": "DECISION",
                "tx_id": tx_id,
                "decision": "COMMIT",
                "commit_seq": self.coord.next_commit_seq,
                "shards": copy.deepcopy(plan),
            }
            self.coord.wal.append_record(rec)
            self.coord.wal.truncate_tail(5)
            self._crash_node("coord")
            return {
                "index": index,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": "torn_wal_decision",
                "crashed_nodes": ["coord"],
            }

        cseq = self.coord.next_commit_seq
        self.coord.commit_seq = cseq
        self.coord.next_commit_seq = cseq + 1
        decision_rec = {
            "type": "DECISION",
            "tx_id": tx_id,
            "decision": "COMMIT",
            "commit_seq": cseq,
            "shards": copy.deepcopy(plan),
        }
        self.coord.wal.append_record(decision_rec)
        self.coord.decisions[tx_id] = decision_rec
        self.coord.active_prepared.pop(tx_id, None)

        if crash_point == "after_decision_before_apply":
            self._crash_node("coord")
            return {
                "index": index,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": "after_decision_before_apply",
                "crashed_nodes": ["coord"],
            }

        if crash_point == "mid_apply":
            if len(shard_ids) >= 2:
                for s in shard_ids[: len(shard_ids) // 2]:
                    s_plan = plan[str(s)]
                    targets = [
                        r for r in self._reachable_replicas(s, "coord") if tx_id in r.prepared
                    ]
                    for r in targets:
                        self._apply_commit_on_replica(
                            r, tx_id, s_plan["epoch"], cseq, s_plan["writes"]
                        )
            elif len(shard_ids) == 1:
                s = shard_ids[0]
                s_plan = plan[str(s)]
                targets = [
                    r for r in self._reachable_replicas(s, "coord") if tx_id in r.prepared
                ]
                partial_count = max(1, len(targets) // 2)
                for r in targets[:partial_count]:
                    self._apply_commit_on_replica(
                        r, tx_id, s_plan["epoch"], cseq, s_plan["writes"]
                    )
            self._crash_node("coord")
            return {
                "index": index,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": "mid_apply",
                "crashed_nodes": ["coord"],
            }

        applied: List[Dict[str, Any]] = []
        all_quorum = True
        for s in shard_ids:
            s_plan = plan[str(s)]
            targets = [r for r in self._reachable_replicas(s, "coord") if tx_id in r.prepared]
            for r in targets:
                self._apply_commit_on_replica(
                    r, tx_id, s_plan["epoch"], cseq, s_plan["writes"]
                )
            if not self._shard_has_quorum_for_tx(s, s_plan):
                all_quorum = False
            for w in s_plan["writes"]:
                applied.append({
                    "key": w["key"],
                    "shard": s,
                    "action": w["action"],
                    "version": w["version"],
                    "epoch": s_plan["epoch"],
                })

        if all_quorum:
            self.coord.wal.append_record({"type": "TX_COMPLETE", "tx_id": tx_id})
            self.coord.completed.add(tx_id)

        out: Dict[str, Any] = {
            "index": index,
            "op": op_name,
            "ok": True,
            "tx_id": tx_id,
            "commit_seq": cseq,
            "shards": shard_ids,
            "applied": applied,
        }
        if crashed_nodes:
            out["crashed_nodes"] = crashed_nodes
        return out

    def _op_batch_write(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        if op_spec.get("tx_id") is not None:
            tx_id = op_spec["tx_id"]
            if not _is_nonempty_str(tx_id):
                return {"index": index, "op": "batch_write", "ok": False, "error": "INVALID_ARG"}
        else:
            tx_id = f"tx-{index}"

        validated = self._validate_writes_and_epochs(op_spec)
        if validated is None:
            return {"index": index, "op": "batch_write", "ok": False, "error": "INVALID_ARG"}
        grouped, explicit_global_epoch, shard_epochs = validated
        shard_ids = sorted(grouped.keys())

        crash_point: Optional[str] = None
        if op_spec.get("crash_point") is not None:
            cp = op_spec["crash_point"]
            if not isinstance(cp, str) or cp not in BATCH_CRASH_POINTS:
                return {"index": index, "op": "batch_write", "ok": False, "error": "INVALID_ARG"}
            crash_point = cp

        crash_target: Optional[str] = None
        if op_spec.get("crash_target") is not None:
            ct = op_spec["crash_target"]
            if not isinstance(ct, str) or ct == "coord" or ct not in self._replicas_by_id:
                return {"index": index, "op": "batch_write", "ok": False, "error": "INVALID_ARG"}
            if self._replicas_by_id[ct].shard not in grouped:
                return {"index": index, "op": "batch_write", "ok": False, "error": "INVALID_ARG"}
            crash_target = ct

        if self.coord.crashed:
            return {
                "index": index,
                "op": "batch_write",
                "ok": False,
                "tx_id": tx_id,
                "error": "COORDINATOR_DOWN",
            }

        if crash_target is not None and not self._can_communicate("coord", crash_target):
            return {"index": index, "op": "batch_write", "ok": False, "error": "INVALID_ARG"}

        if tx_id in self.coord.decisions or tx_id in self.coord.active_prepared:
            return {
                "index": index,
                "op": "batch_write",
                "ok": False,
                "tx_id": tx_id,
                "error": "DUPLICATE_TX",
            }

        plan, err_resp, prepared_reps = self._run_prepare_phase(
            index=index,
            op_name="batch_write",
            tx_id=tx_id,
            grouped=grouped,
            explicit_global_epoch=explicit_global_epoch,
            shard_epochs=shard_epochs,
            crash_point=crash_point,
            crash_target=crash_target,
        )
        if err_resp is not None or plan is None:
            return err_resp or {
                "index": index,
                "op": "batch_write",
                "ok": False,
                "error": "INTERNAL_ERROR",
            }

        crashed_nodes: Optional[List[str]] = None
        if crash_point == "participant_crash_after_prepare":
            if crash_target is not None:
                target_id = crash_target
            else:
                target_id = prepared_reps[shard_ids[-1]][-1]
            self._crash_node(target_id)
            crashed_nodes = [target_id]

        return self._run_decision_and_apply(
            index=index,
            op_name="batch_write",
            tx_id=tx_id,
            plan=plan,
            crash_point=crash_point,
            crashed_nodes=crashed_nodes,
        )

    def _op_prepare_tx(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = op_spec.get("tx_id")
        if not _is_nonempty_str(tx_id):
            return {"index": index, "op": "prepare_tx", "ok": False, "error": "INVALID_ARG"}

        validated = self._validate_writes_and_epochs(op_spec)
        if validated is None:
            return {"index": index, "op": "prepare_tx", "ok": False, "error": "INVALID_ARG"}
        grouped, explicit_global_epoch, shard_epochs = validated

        if self.coord.crashed:
            return {
                "index": index,
                "op": "prepare_tx",
                "ok": False,
                "tx_id": tx_id,
                "error": "COORDINATOR_DOWN",
            }

        if tx_id in self.coord.decisions or tx_id in self.coord.active_prepared:
            return {
                "index": index,
                "op": "prepare_tx",
                "ok": False,
                "tx_id": tx_id,
                "error": "DUPLICATE_TX",
            }

        plan, err_resp, _prepared_reps = self._run_prepare_phase(
            index=index,
            op_name="prepare_tx",
            tx_id=tx_id,
            grouped=grouped,
            explicit_global_epoch=explicit_global_epoch,
            shard_epochs=shard_epochs,
        )
        if err_resp is not None or plan is None:
            return err_resp or {
                "index": index,
                "op": "prepare_tx",
                "ok": False,
                "error": "INTERNAL_ERROR",
            }

        self.coord.active_prepared[tx_id] = plan
        shard_ids = sorted(grouped.keys())
        locked_keys = sorted(w["key"] for ws in grouped.values() for w in ws)
        return {
            "index": index,
            "op": "prepare_tx",
            "ok": True,
            "tx_id": tx_id,
            "shards": shard_ids,
            "locked_keys": locked_keys,
        }

    def _check_tx_active_error(self, tx_id: str) -> Optional[str]:
        if tx_id in self.coord.active_prepared:
            return None
        decision = self.coord.decisions.get(tx_id)
        if decision is not None:
            if decision.get("decision") == "COMMIT":
                return "TX_ALREADY_COMMITTED"
            return "TX_ALREADY_ABORTED"
        return "TX_NOT_FOUND"

    def _op_commit_tx(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = op_spec.get("tx_id")
        if not _is_nonempty_str(tx_id):
            return {"index": index, "op": "commit_tx", "ok": False, "error": "INVALID_ARG"}

        crash_point: Optional[str] = None
        if op_spec.get("crash_point") is not None:
            cp = op_spec["crash_point"]
            if not isinstance(cp, str) or cp not in COMMIT_CRASH_POINTS:
                return {"index": index, "op": "commit_tx", "ok": False, "error": "INVALID_ARG"}
            crash_point = cp

        if self.coord.crashed:
            return {
                "index": index,
                "op": "commit_tx",
                "ok": False,
                "tx_id": tx_id,
                "error": "COORDINATOR_DOWN",
            }

        status_err = self._check_tx_active_error(tx_id)
        if status_err is not None:
            return {
                "index": index,
                "op": "commit_tx",
                "ok": False,
                "tx_id": tx_id,
                "error": status_err,
            }

        plan = self.coord.active_prepared[tx_id]
        return self._run_decision_and_apply(
            index=index,
            op_name="commit_tx",
            tx_id=tx_id,
            plan=plan,
            crash_point=crash_point,
        )

    def _op_abort_tx(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = op_spec.get("tx_id")
        if not _is_nonempty_str(tx_id):
            return {"index": index, "op": "abort_tx", "ok": False, "error": "INVALID_ARG"}

        if self.coord.crashed:
            return {
                "index": index,
                "op": "abort_tx",
                "ok": False,
                "tx_id": tx_id,
                "error": "COORDINATOR_DOWN",
            }

        status_err = self._check_tx_active_error(tx_id)
        if status_err is not None:
            return {
                "index": index,
                "op": "abort_tx",
                "ok": False,
                "tx_id": tx_id,
                "error": status_err,
            }

        plan = self.coord.active_prepared.pop(tx_id)
        shard_ids = sorted(int(sk) for sk in plan.keys())
        released_keys = sorted(
            w["key"] for s_plan in plan.values() for w in s_plan["writes"]
        )
        self._persist_abort_decision(tx_id, shard_ids, release_replicas=True)
        return {
            "index": index,
            "op": "abort_tx",
            "ok": True,
            "tx_id": tx_id,
            "shards": shard_ids,
            "released_keys": released_keys,
        }

    # ------------------------------------------------------------------
    # Fault injection, recovery, partitioning, election & inspection
    # ------------------------------------------------------------------

    def _op_crash(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        nodes = op_spec.get("nodes")
        if (
            not isinstance(nodes, list)
            or not all(isinstance(n, str) and n in self._valid_nodes for n in nodes)
        ):
            return {"index": index, "op": "crash", "ok": False, "error": "INVALID_ARG"}

        unique_nodes = sorted(set(nodes))
        for nid in unique_nodes:
            self._crash_node(nid)
        return {
            "index": index,
            "op": "crash",
            "ok": True,
            "crashed_nodes": unique_nodes,
        }

    def _op_corrupt_wal(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        node = op_spec.get("node")
        if not isinstance(node, str) or node not in self._valid_nodes:
            return {"index": index, "op": "corrupt_wal", "ok": False, "error": "INVALID_ARG"}

        mode = "truncate_tail"
        if op_spec.get("mode") is not None:
            m = op_spec["mode"]
            if m not in ("truncate_tail", "flip_byte"):
                return {"index": index, "op": "corrupt_wal", "ok": False, "error": "INVALID_ARG"}
            mode = m

        num_bytes = 4 if mode == "truncate_tail" else 1
        if op_spec.get("bytes") is not None:
            nb = op_spec["bytes"]
            if not _is_valid_int(nb) or nb < 1:
                return {"index": index, "op": "corrupt_wal", "ok": False, "error": "INVALID_ARG"}
            num_bytes = nb

        wal = self.coord.wal if node == "coord" else self._replicas_by_id[node].wal
        corrupted = len(wal.raw) > 0
        if corrupted:
            if mode == "truncate_tail":
                wal.truncate_tail(num_bytes)
            else:
                wal.corrupt_tail_byte(num_bytes)
        return {
            "index": index,
            "op": "corrupt_wal",
            "ok": True,
            "node": node,
            "mode": mode,
            "corrupted": corrupted,
        }

    def _op_recover(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        if op_spec.get("nodes") is not None:
            nodes = op_spec["nodes"]
            if (
                not isinstance(nodes, list)
                or not all(isinstance(n, str) and n in self._valid_nodes for n in nodes)
            ):
                return {"index": index, "op": "recover", "ok": False, "error": "INVALID_ARG"}
            selected = sorted(set(nodes))
        else:
            selected = [nid for nid in sorted(self._valid_nodes) if self._is_crashed(nid)]

        # Step 1: WAL replay (coordinator first, then replicas in sorted order).
        recovered_nodes: List[str] = []
        torn_discarded = 0
        ordered = (["coord"] if "coord" in selected else []) + [
            nid for nid in selected if nid != "coord"
        ]
        for nid in ordered:
            if not self._is_crashed(nid):
                continue
            if nid == "coord":
                torn_discarded += self._recover_coord()
            else:
                torn_discarded += self._recover_replica(self._replicas_by_id[nid])
            recovered_nodes.append(nid)

        # Step 2: 2PC resolution when coordinator is alive.
        rolled_forward: Set[str] = set()
        rolled_back: Set[str] = set()
        if not self.coord.crashed:
            # 2.1 Roll-forward uncompleted COMMIT decisions in ascending commit_seq order.
            uncompleted = [
                (dec["commit_seq"], tx_id, dec)
                for tx_id, dec in self.coord.decisions.items()
                if dec.get("decision") == "COMMIT" and tx_id not in self.coord.completed
            ]
            uncompleted.sort(key=lambda item: item[0])

            for cseq, tx_id, dec in uncompleted:
                shards_plan = dec["shards"]
                shard_ids = sorted(int(sk) for sk in shards_plan.keys())
                all_quorum = True
                for s in shard_ids:
                    s_plan = shards_plan[str(s)]
                    for r in self._reachable_replicas(s, "coord"):
                        if tx_id in r.prepared or not self._replica_has_all_tx_writes(r, s_plan):
                            self._apply_commit_on_replica(
                                r, tx_id, s_plan["epoch"], cseq, s_plan["writes"]
                            )
                            rolled_forward.add(tx_id)
                    if not self._shard_has_quorum_for_tx(s, s_plan):
                        all_quorum = False
                if all_quorum:
                    self.coord.wal.append_record({"type": "TX_COMPLETE", "tx_id": tx_id})
                    self.coord.completed.add(tx_id)

            # 2.2 Resolve remaining in-doubt PREPARE locks across reachable live replicas.
            for shard in self.shards:
                for r in self._reachable_replicas(shard.shard_id, "coord"):
                    for tx_id in sorted(list(r.prepared.keys())):
                        dec = self.coord.decisions.get(tx_id)
                        if dec is not None and dec.get("decision") == "COMMIT":
                            s_plan = dec["shards"][str(shard.shard_id)]
                            self._apply_commit_on_replica(
                                r,
                                tx_id,
                                s_plan["epoch"],
                                dec["commit_seq"],
                                s_plan["writes"],
                            )
                            rolled_forward.add(tx_id)
                        elif dec is not None and dec.get("decision") == "ABORT":
                            self._apply_abort_on_replica(r, tx_id)
                            rolled_back.add(tx_id)
                        elif tx_id not in self.coord.active_prepared:
                            self._persist_abort_decision(
                                tx_id, [shard.shard_id], release_replicas=False
                            )
                            self._apply_abort_on_replica(r, tx_id)
                            rolled_back.add(tx_id)

        return {
            "index": index,
            "op": "recover",
            "ok": True,
            "recovered_nodes": sorted(recovered_nodes),
            "torn_records_discarded": torn_discarded,
            "rolled_forward": sorted(rolled_forward),
            "rolled_back": sorted(rolled_back),
        }

    def _op_partition(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        has_isolated = "isolated" in op_spec
        has_groups = "groups" in op_spec
        if has_isolated == has_groups:
            return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}

        new_map: Dict[str, int] = {nid: 0 for nid in self._valid_nodes}
        if has_isolated:
            isolated = op_spec["isolated"]
            if (
                not isinstance(isolated, list)
                or not isolated
                or not all(isinstance(n, str) and n in self._valid_nodes for n in isolated)
            ):
                return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}
            for nid in isolated:
                new_map[nid] = 1
        else:
            groups = op_spec["groups"]
            if not isinstance(groups, list) or not groups:
                return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}
            seen: Set[str] = set()
            for gid, grp in enumerate(groups):
                if not isinstance(grp, list) or not grp:
                    return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}
                for nid in grp:
                    if not isinstance(nid, str) or nid not in self._valid_nodes or nid in seen:
                        return {
                            "index": index,
                            "op": "partition",
                            "ok": False,
                            "error": "INVALID_ARG",
                        }
                    seen.add(nid)
                    new_map[nid] = gid

        self.partitions = new_map
        buckets: Dict[int, List[str]] = {}
        for nid, gid in self.partitions.items():
            buckets.setdefault(gid, []).append(nid)
        canonical = sorted(sorted(members) for members in buckets.values() if members)
        return {"index": index, "op": "partition", "ok": True, "groups": canonical}

    def _op_heal(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        for nid in self._valid_nodes:
            self.partitions[nid] = 0
        return {"index": index, "op": "heal", "ok": True}

    def _op_elect_leader(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        shard_id, rep_id = op_spec.get("shard"), op_spec.get("replica")
        if (
            not _is_valid_int(shard_id)
            or not _is_valid_int(rep_id)
            or not (0 <= shard_id < self.num_shards)
            or not (0 <= rep_id < self.replication_factor)
        ):
            return {"index": index, "op": "elect_leader", "ok": False, "error": "INVALID_ARG"}

        explicit_epoch: Optional[int] = None
        if op_spec.get("epoch") is not None:
            ep = op_spec["epoch"]
            if not _is_valid_int(ep) or ep < 1:
                return {"index": index, "op": "elect_leader", "ok": False, "error": "INVALID_ARG"}
            explicit_epoch = ep

        shard = self.shards[shard_id]
        cand = shard.replicas[rep_id]
        if cand.crashed:
            return {
                "index": index,
                "op": "elect_leader",
                "ok": False,
                "shard": shard_id,
                "replica": rep_id,
                "error": "NODE_DOWN",
            }

        reachable = self._reachable_replicas(shard_id, cand.node_id)
        if len(reachable) < self.quorum:
            return {
                "index": index,
                "op": "elect_leader",
                "ok": False,
                "shard": shard_id,
                "replica": rep_id,
                "error": "QUORUM_UNAVAILABLE",
            }

        max_promised = max(r.promised_epoch for r in reachable)
        if explicit_epoch is not None:
            if explicit_epoch <= max_promised:
                return {
                    "index": index,
                    "op": "elect_leader",
                    "ok": False,
                    "shard": shard_id,
                    "replica": rep_id,
                    "error": "STALE_EPOCH",
                }
            new_epoch = explicit_epoch
        else:
            new_epoch = max_promised + 1

        for r in reachable:
            r.wal.append_record({"type": "EPOCH", "epoch": new_epoch})
            r.promised_epoch = new_epoch

        all_keys = sorted({k for r in reachable for k in r.store})
        for key in all_keys:
            union = self._collect_union(reachable, key)
            self._repair_key_on_replicas(reachable, key, union)

        if new_epoch > shard.epoch:
            shard.epoch = new_epoch
            shard.leader = rep_id

        return {
            "index": index,
            "op": "elect_leader",
            "ok": True,
            "shard": shard_id,
            "leader": rep_id,
            "epoch": new_epoch,
            "quorum_replicas": [r.node_id for r in reachable],
        }

    def _op_inspect_replica(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        shard_id, rep_id = op_spec.get("shard"), op_spec.get("replica")
        if (
            not _is_valid_int(shard_id)
            or not _is_valid_int(rep_id)
            or not (0 <= shard_id < self.num_shards)
            or not (0 <= rep_id < self.replication_factor)
        ):
            return {"index": index, "op": "inspect_replica", "ok": False, "error": "INVALID_ARG"}

        rep = self.shards[shard_id].replicas[rep_id]
        if rep.crashed:
            return {
                "index": index,
                "op": "inspect_replica",
                "ok": True,
                "node": rep.node_id,
                "crashed": True,
                "promised_epoch": None,
                "active_locks": [],
                "keys": {},
            }

        keys_out: Dict[str, Any] = {}
        for k in sorted(rep.store.keys()):
            versions = rep.store[k]
            if not versions:
                continue
            entry = versions[max(versions.keys())]
            keys_out[k] = {
                "value": copy.deepcopy(entry.value),
                "tombstone": entry.tombstone,
                "version": entry.version,
                "epoch": entry.epoch,
                "commit_seq": entry.commit_seq,
            }

        return {
            "index": index,
            "op": "inspect_replica",
            "ok": True,
            "node": rep.node_id,
            "crashed": False,
            "promised_epoch": rep.promised_epoch,
            "active_locks": sorted(self._replica_locked_keys(rep)),
            "keys": keys_out,
        }

    # ------------------------------------------------------------------
    # Final state snapshot
    # ------------------------------------------------------------------

    def build_final_state(self) -> Dict[str, Any]:
        shards_out: Dict[str, Any] = {}
        for shard in self.shards:
            live = [r for r in shard.replicas if not r.crashed]
            active_locks: Set[str] = set()
            all_keys: Set[str] = set()
            for r in live:
                active_locks.update(self._replica_locked_keys(r))
                all_keys.update(r.store.keys())

            committed: Dict[str, Any] = {}
            for k in sorted(all_keys):
                union = self._collect_union(live, k)
                winner = self._select_winner(union, snapshot_seq=None)
                if winner is not None and not winner.tombstone:
                    committed[k] = {
                        "value": copy.deepcopy(winner.value),
                        "version": winner.version,
                        "epoch": winner.epoch,
                        "commit_seq": winner.commit_seq,
                    }

            shards_out[str(shard.shard_id)] = {
                "epoch": shard.epoch,
                "leader": shard.leader,
                "active_locks": sorted(active_locks),
                "committed_keys": committed,
            }
        return {
            "commit_seq": None if self.coord.crashed else self.coord.commit_seq,
            "shards": shards_out,
        }


def run(workload: Dict[str, Any]) -> Dict[str, Any]:
    """Execute a deterministic storage engine workload without mutating input."""
    data = copy.deepcopy(workload)
    cfg = data.get("config") or {}
    cluster = StorageCluster(
        num_shards=cfg.get("num_shards", 4),
        replication_factor=cfg.get("replication_factor", 3),
        key_shards=cfg.get("key_shards"),
    )
    results: List[Dict[str, Any]] = []
    for idx, op_spec in enumerate(data.get("operations") or []):
        results.append(cluster.execute(idx, op_spec))
    return {
        "results": results,
        "final_state": cluster.build_final_state(),
    }


def main(argv: Optional[List[str]] = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        sys.stderr.write("Usage: python3 engine.py <workload.json>\n")
        return 2
    with open(args[0], "r", encoding="utf-8") as fh:
        workload = json.load(fh)
    output = run(workload)
    sys.stdout.write(json.dumps(output, indent=2, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
