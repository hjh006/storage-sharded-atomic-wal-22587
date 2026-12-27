from __future__ import annotations

"""Sharded Replicated Key-Value Storage Engine (Reference Implementation).

Implements:
1. Atomic Cross-Shard Batch Writes via Two-Phase Commit (2PC) over Framed CRC32 WAL
2. Crash-Point Injection, Torn WAL Truncation/CRC32 Recovery & Idempotent Replay
3. Multi-Replica Quorum Writes/Reads, Versioned Tombstones & Read-Repair
4. Network Partitions & Monotonic Epoch Fencing (Split-Brain Protection)
5. Cross-Shard Snapshot Isolation (`snapshot_seq`), `batch_get`, & Lock Conflict Handling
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

VALID_BATCH_CRASH_POINTS = {
    "mid_prepare",
    "torn_wal_prepare",
    "after_prepare_before_decision",
    "torn_wal_decision",
    "after_decision_before_apply",
    "mid_apply",
    "participant_crash_after_prepare",
}

VALID_COMMIT_CRASH_POINTS = {
    "torn_wal_decision",
    "after_decision_before_apply",
    "mid_apply",
}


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


@dataclass
class VersionEntry:
    epoch: int
    version: int
    commit_seq: int
    value: Any
    tombstone: bool = False


@dataclass
class VirtualDiskWAL:
    """Byte-addressable persistent Write-Ahead Log with CRC32 framing."""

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

    def recover_valid_records(self) -> Tuple[List[Dict[str, Any]], int]:
        """Validate all framed WAL records; truncate torn or corrupted tail bytes."""
        records: List[Dict[str, Any]] = []
        offset = 0
        total = len(self.raw)
        torn_discarded = 0

        while offset < total:
            if offset + WAL_HEADER_SIZE > total:
                torn_discarded = 1
                break
            magic, length, stored_crc = struct.unpack(
                WAL_HEADER_FMT,
                bytes(self.raw[offset : offset + WAL_HEADER_SIZE]),
            )
            if magic != WAL_MAGIC or offset + WAL_HEADER_SIZE + length > total:
                torn_discarded = 1
                break
            payload = bytes(self.raw[offset + WAL_HEADER_SIZE : offset + WAL_HEADER_SIZE + length])
            actual_crc = zlib.crc32(payload) & 0xFFFFFFFF
            if actual_crc != stored_crc:
                torn_discarded = 1
                break
            try:
                parsed = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                torn_discarded = 1
                break
            if not isinstance(parsed, dict):
                torn_discarded = 1
                break
            records.append(parsed)
            offset += WAL_HEADER_SIZE + length

        if torn_discarded:
            del self.raw[offset:]
        return records, torn_discarded


@dataclass
class ReplicaState:
    shard: int
    replica: int
    node_id: str
    wal: VirtualDiskWAL = field(default_factory=VirtualDiskWAL)
    crashed: bool = False
    promised_epoch: int = 1
    # Per-key version map keyed by (epoch, version) preserving tombstones & snapshot history.
    store: Dict[str, Dict[Tuple[int, int], VersionEntry]] = field(default_factory=dict)
    key_versions: Dict[str, int] = field(default_factory=dict)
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
    active_prepared: Dict[str, Dict[str, Any]] = field(default_factory=dict)


class StorageCluster:
    """Full sharded replicated KV storage engine with 2PC, WAL recovery, quorum & fencing."""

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
        self.nodes_by_id: Dict[str, Any] = {"coord": self.coord}
        self.partitions: Dict[str, int] = {"coord": 0}
        for s in range(num_shards):
            reps: List[ReplicaState] = []
            for r in range(replication_factor):
                nid = f"s{s}-r{r}"
                rep = ReplicaState(shard=s, replica=r, node_id=nid)
                reps.append(rep)
                self.nodes_by_id[nid] = rep
                self.partitions[nid] = 0
            self.shards.append(ShardState(shard_id=s, epoch=1, leader=0, replicas=reps))

    # ------------------------------------------------------------------
    # Low-level topology, WAL & state helpers
    # ------------------------------------------------------------------

    def _route(self, key: str) -> int:
        return route_key(key, self.num_shards, self.key_shards)

    def _is_crashed(self, node_id: str) -> bool:
        return bool(self.nodes_by_id[node_id].crashed)

    def _can_communicate(self, node_a: str, node_b: str) -> bool:
        if self._is_crashed(node_a) or self._is_crashed(node_b):
            return False
        return self.partitions[node_a] == self.partitions[node_b]

    def _reachable_replicas(self, shard_id: int, sender: str = "coord") -> List[ReplicaState]:
        return [
            rep
            for rep in self.shards[shard_id].replicas
            if not rep.crashed and self._can_communicate(sender, rep.node_id)
        ]

    def _apply_entry(self, rep: ReplicaState, key: str, entry: VersionEntry) -> bool:
        """Idempotently install a committed version entry (including tombstones)."""
        prev_max = rep.key_versions.get(key, 0)
        if entry.version > prev_max:
            rep.key_versions[key] = entry.version
        versions = rep.store.setdefault(key, {})
        ver_key = (entry.epoch, entry.version)
        if ver_key in versions:
            return False
        versions[ver_key] = VersionEntry(
            epoch=entry.epoch,
            version=entry.version,
            commit_seq=entry.commit_seq,
            value=copy.deepcopy(entry.value),
            tombstone=entry.tombstone,
        )
        return True

    def _latest_entry(self, rep: ReplicaState, key: str) -> Optional[VersionEntry]:
        versions = rep.store.get(key)
        if not versions:
            return None
        return max(versions.values(), key=lambda e: (e.epoch, e.version))

    def _replica_has_conflict(self, rep: ReplicaState, key: str, tx_id: str) -> bool:
        for other_tx, prep in rep.prepared.items():
            if other_tx == tx_id:
                continue
            for w in prep["writes"]:
                if w["key"] == key:
                    return True
        return False

    def _crash_node(self, node_id: str) -> None:
        node = self.nodes_by_id[node_id]
        node.crashed = True
        if isinstance(node, CoordinatorState):
            node.commit_seq = 0
            node.next_commit_seq = 1
            node.decisions.clear()
            node.completed.clear()
            node.active_prepared.clear()
        else:
            node.promised_epoch = 1
            node.store.clear()
            node.key_versions.clear()
            node.prepared.clear()

    def _replay_node_wal(self, node_id: str) -> int:
        """Restart a crashed node solely from its persistent WAL bytes."""
        node = self.nodes_by_id[node_id]
        node.crashed = False
        records, torn_discarded = node.wal.recover_valid_records()

        if isinstance(node, CoordinatorState):
            node.commit_seq = 0
            node.next_commit_seq = 1
            node.decisions.clear()
            node.completed.clear()
            node.active_prepared.clear()
            for rec in records:
                rtype = rec.get("type")
                if rtype == "DECISION":
                    tx_id = rec["tx_id"]
                    node.decisions[tx_id] = rec
                    if rec.get("decision") == "COMMIT":
                        cseq = int(rec["commit_seq"])
                        if cseq > node.commit_seq:
                            node.commit_seq = cseq
                            node.next_commit_seq = cseq + 1
                elif rtype == "TX_COMPLETE":
                    node.completed.add(rec["tx_id"])
            return torn_discarded

        # Replica recovery from durable WAL
        node.promised_epoch = 1
        node.store.clear()
        node.key_versions.clear()
        node.prepared.clear()
        for rec in records:
            rtype = rec.get("type")
            if rtype == "EPOCH":
                ep = int(rec["epoch"])
                if ep > node.promised_epoch:
                    node.promised_epoch = ep
            elif rtype == "PREPARE":
                node.prepared[rec["tx_id"]] = rec
            elif rtype == "COMMIT":
                tx_id = rec["tx_id"]
                ep = int(rec["epoch"])
                cseq = int(rec["commit_seq"])
                for w in rec["writes"]:
                    entry = VersionEntry(
                        epoch=ep,
                        version=int(w["version"]),
                        commit_seq=cseq,
                        value=copy.deepcopy(w.get("value")),
                        tombstone=bool(w.get("tombstone", False)),
                    )
                    self._apply_entry(node, w["key"], entry)
                node.prepared.pop(tx_id, None)
            elif rtype == "ABORT":
                node.prepared.pop(rec["tx_id"], None)
            elif rtype == "REPAIR":
                entry = VersionEntry(
                    epoch=int(rec["epoch"]),
                    version=int(rec["version"]),
                    commit_seq=int(rec["commit_seq"]),
                    value=copy.deepcopy(rec.get("value")),
                    tombstone=bool(rec.get("tombstone", False)),
                )
                self._apply_entry(node, rec["key"], entry)
        return torn_discarded

    def _apply_commit_to_replica(
        self,
        rep: ReplicaState,
        tx_id: str,
        epoch: int,
        commit_seq: int,
        writes: List[Dict[str, Any]],
    ) -> bool:
        """Persist COMMIT to replica WAL and apply writes idempotently."""
        changed = False
        had_prepared = tx_id in rep.prepared
        for w in writes:
            entry = VersionEntry(
                epoch=epoch,
                version=int(w["version"]),
                commit_seq=commit_seq,
                value=copy.deepcopy(w.get("value")),
                tombstone=bool(w.get("tombstone", False)),
            )
            if self._apply_entry(rep, w["key"], entry):
                changed = True
        if had_prepared or changed:
            rep.wal.append_record(
                {
                    "type": "COMMIT",
                    "tx_id": tx_id,
                    "shard": rep.shard,
                    "epoch": epoch,
                    "commit_seq": commit_seq,
                    "writes": copy.deepcopy(writes),
                }
            )
            rep.prepared.pop(tx_id, None)
            return True
        return False

    def _apply_abort_to_replica(self, rep: ReplicaState, tx_id: str) -> bool:
        if tx_id not in rep.prepared:
            return False
        rep.wal.append_record({"type": "ABORT", "tx_id": tx_id, "shard": rep.shard})
        rep.prepared.pop(tx_id, None)
        return True

    def _abort_prepared_shards(
        self,
        tx_id: str,
        prepared_plan: Dict[int, Dict[str, Any]],
        log_coord_decision: bool = True,
    ) -> None:
        if not prepared_plan:
            return
        if log_coord_decision and not self.coord.crashed:
            dec = {"type": "DECISION", "decision": "ABORT", "tx_id": tx_id}
            self.coord.wal.append_record(dec)
            self.coord.decisions[tx_id] = dec
        for shard_id in sorted(prepared_plan.keys()):
            for rep in self._reachable_replicas(shard_id, "coord"):
                self._apply_abort_to_replica(rep, tx_id)

    def _quorum_read_key(
        self,
        key: str,
        sender: str,
        snapshot_seq: Optional[int],
        read_repair: bool,
    ) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
        shard_id = self._route(key)
        reachable = self._reachable_replicas(shard_id, sender)
        if len(reachable) < self.quorum:
            return "QUORUM_UNAVAILABLE", None

        union: Dict[Tuple[int, int], VersionEntry] = {}
        for rep in reachable:
            for vk, entry in rep.store.get(key, {}).items():
                union[vk] = entry

        repaired: List[str] = []
        if read_repair and union:
            sorted_vks = sorted(union.keys())
            for rep in reachable:
                r_vers = rep.store.get(key, {})
                missing = [union[vk] for vk in sorted_vks if vk not in r_vers]
                if missing:
                    for e in missing:
                        rep.wal.append_record(
                            {
                                "type": "REPAIR",
                                "shard": shard_id,
                                "key": key,
                                "epoch": e.epoch,
                                "version": e.version,
                                "commit_seq": e.commit_seq,
                                "value": copy.deepcopy(e.value),
                                "tombstone": e.tombstone,
                            }
                        )
                        self._apply_entry(rep, key, e)
                    repaired.append(rep.node_id)

        if snapshot_seq is None:
            candidates = list(union.values())
        else:
            candidates = [e for e in union.values() if e.commit_seq <= snapshot_seq]

        if not candidates:
            return None, {
                "key": key,
                "shard": shard_id,
                "found": False,
                "value": None,
                "version": None,
                "epoch": None,
                "commit_seq": None,
                "repaired_replicas": repaired,
            }

        winner = max(candidates, key=lambda e: (e.epoch, e.version))
        if winner.tombstone:
            return None, {
                "key": key,
                "shard": shard_id,
                "found": False,
                "value": None,
                "version": None,
                "epoch": None,
                "commit_seq": None,
                "repaired_replicas": repaired,
            }
        return None, {
            "key": key,
            "shard": shard_id,
            "found": True,
            "value": copy.deepcopy(winner.value),
            "version": winner.version,
            "epoch": winner.epoch,
            "commit_seq": winner.commit_seq,
            "repaired_replicas": repaired,
        }

    # ------------------------------------------------------------------
    # Operation dispatch
    # ------------------------------------------------------------------

    def execute(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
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
    # Single-shard replicated & fenced operations
    # ------------------------------------------------------------------

    def _execute_single_shard_mutation(
        self,
        index: int,
        op_name: str,
        op_spec: Dict[str, Any],
        is_delete: bool,
    ) -> Dict[str, Any]:
        key = op_spec.get("key")
        if not isinstance(key, str) or not key:
            return {"index": index, "op": op_name, "ok": False, "error": "INVALID_ARG"}
        if not is_delete and "value" not in op_spec:
            return {"index": index, "op": op_name, "ok": False, "error": "INVALID_ARG"}

        explicit_epoch = op_spec.get("epoch")
        if explicit_epoch is not None and (not _is_valid_int(explicit_epoch) or explicit_epoch < 1):
            return {"index": index, "op": op_name, "ok": False, "error": "INVALID_ARG"}

        via_replica = op_spec.get("via_replica")
        if via_replica is not None and (
            not _is_valid_int(via_replica) or not (0 <= via_replica < self.replication_factor)
        ):
            return {"index": index, "op": op_name, "ok": False, "error": "INVALID_ARG"}

        tx_id = op_spec.get("tx_id")
        if tx_id is None:
            tx_id = f"tx-{index}"
        elif not isinstance(tx_id, str) or not tx_id:
            return {"index": index, "op": op_name, "ok": False, "error": "INVALID_ARG"}

        shard_id = self._route(key)
        shard = self.shards[shard_id]

        if via_replica is None:
            if self.coord.crashed:
                return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "COORDINATOR_DOWN"}
            sender = "coord"
        else:
            sender_rep = shard.replicas[via_replica]
            if sender_rep.crashed:
                return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "NODE_DOWN"}
            sender = sender_rep.node_id

        reachable = self._reachable_replicas(shard_id, sender)
        max_promised = max((r.promised_epoch for r in reachable), default=0)

        if explicit_epoch is not None:
            write_epoch = explicit_epoch
        elif via_replica is not None:
            write_epoch = shard.replicas[via_replica].promised_epoch
        else:
            write_epoch = max_promised if reachable else shard.epoch

        if reachable and write_epoch < max_promised:
            if via_replica is not None:
                srep = shard.replicas[via_replica]
                if srep.promised_epoch < max_promised:
                    srep.promised_epoch = max_promised
                    srep.wal.append_record(
                        {"type": "EPOCH", "shard": shard_id, "epoch": max_promised, "leader": shard.leader}
                    )
            return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "STALE_EPOCH"}

        if explicit_epoch is not None and reachable and write_epoch > max_promised:
            return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "INVALID_EPOCH"}

        if len(reachable) < self.quorum:
            return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "QUORUM_UNAVAILABLE"}

        if self.coord.crashed:
            return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "COORDINATOR_DOWN"}
        if not self._can_communicate(sender, "coord"):
            return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "QUORUM_UNAVAILABLE"}

        if tx_id in self.coord.decisions or tx_id in self.coord.active_prepared:
            return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "DUPLICATE_TX"}

        for rep in reachable:
            if self._replica_has_conflict(rep, key, tx_id):
                return {"index": index, "op": op_name, "ok": False, "key": key, "shard": shard_id, "error": "TX_CONFLICT"}

        # Compute version and prior existence across quorum
        prev_ver = max((r.key_versions.get(key, 0) for r in reachable), default=0)
        new_ver = prev_ver + 1

        existed = False
        if is_delete:
            best_existing: Optional[VersionEntry] = None
            for rep in reachable:
                le = self._latest_entry(rep, key)
                if le is not None and (best_existing is None or (le.epoch, le.version) > (best_existing.epoch, best_existing.version)):
                    best_existing = le
            existed = best_existing is not None and not best_existing.tombstone

        val = None if is_delete else copy.deepcopy(op_spec["value"])
        w_item = {
            "key": key,
            "action": "delete" if is_delete else "put",
            "value": val,
            "tombstone": is_delete,
            "version": new_ver,
        }

        # Phase 1: Durable PREPARE on reachable quorum replicas
        prep_rec = {
            "type": "PREPARE",
            "tx_id": tx_id,
            "shard": shard_id,
            "epoch": write_epoch,
            "writes": [w_item],
        }
        for rep in reachable:
            rep.wal.append_record(prep_rec)
            rep.prepared[tx_id] = copy.deepcopy(prep_rec)

        # Coordinator durable DECISION=COMMIT
        cseq = self.coord.next_commit_seq
        dec_rec = {
            "type": "DECISION",
            "decision": "COMMIT",
            "tx_id": tx_id,
            "commit_seq": cseq,
            "shards": {str(shard_id): {"epoch": write_epoch, "writes": [copy.deepcopy(w_item)]}},
        }
        self.coord.wal.append_record(dec_rec)
        self.coord.decisions[tx_id] = dec_rec
        self.coord.commit_seq = cseq
        self.coord.next_commit_seq = cseq + 1

        # Phase 2: Durable COMMIT & apply on reachable replicas
        written_nodes: List[str] = []
        for rep in reachable:
            self._apply_commit_to_replica(rep, tx_id, write_epoch, cseq, [w_item])
            written_nodes.append(rep.node_id)

        self.coord.wal.append_record({"type": "TX_COMPLETE", "tx_id": tx_id})
        self.coord.completed.add(tx_id)

        out: Dict[str, Any] = {
            "index": index,
            "op": op_name,
            "ok": True,
            "key": key,
            "shard": shard_id,
            "version": new_ver,
            "epoch": write_epoch,
            "commit_seq": cseq,
            "written_replicas": written_nodes,
        }
        if is_delete:
            out["existed"] = existed
        return out

    def _op_put(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        return self._execute_single_shard_mutation(index, "put", op_spec, is_delete=False)

    def _op_delete(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        return self._execute_single_shard_mutation(index, "delete", op_spec, is_delete=True)

    def _op_get(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        key = op_spec.get("key")
        if not isinstance(key, str) or not key:
            return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}

        snapshot_seq = op_spec.get("snapshot_seq")
        if snapshot_seq is not None and (not _is_valid_int(snapshot_seq) or snapshot_seq < 0):
            return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}

        read_repair = op_spec.get("read_repair", True)
        if not isinstance(read_repair, bool):
            return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}

        via_replica = op_spec.get("via_replica")
        if via_replica is not None and (
            not _is_valid_int(via_replica) or not (0 <= via_replica < self.replication_factor)
        ):
            return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}

        shard_id = self._route(key)
        if via_replica is None:
            if self.coord.crashed:
                return {"index": index, "op": "get", "ok": False, "key": key, "shard": shard_id, "error": "COORDINATOR_DOWN"}
            sender = "coord"
        else:
            srep = self.shards[shard_id].replicas[via_replica]
            if srep.crashed:
                return {"index": index, "op": "get", "ok": False, "key": key, "shard": shard_id, "error": "NODE_DOWN"}
            sender = srep.node_id

        err, res = self._quorum_read_key(key, sender, snapshot_seq, read_repair)
        if err is not None or res is None:
            return {"index": index, "op": "get", "ok": False, "key": key, "shard": shard_id, "error": err}
        out = {"index": index, "op": "get", "ok": True}
        out.update(res)
        return out

    def _op_batch_get(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        keys = op_spec.get("keys")
        if not isinstance(keys, list) or not keys or not all(isinstance(k, str) and k for k in keys):
            return {"index": index, "op": "batch_get", "ok": False, "error": "INVALID_ARG"}

        snapshot_seq = op_spec.get("snapshot_seq")
        if snapshot_seq is not None and (not _is_valid_int(snapshot_seq) or snapshot_seq < 0):
            return {"index": index, "op": "batch_get", "ok": False, "error": "INVALID_ARG"}

        read_repair = op_spec.get("read_repair", True)
        if not isinstance(read_repair, bool):
            return {"index": index, "op": "batch_get", "ok": False, "error": "INVALID_ARG"}

        if self.coord.crashed:
            return {"index": index, "op": "batch_get", "ok": False, "error": "COORDINATOR_DOWN"}

        # Pre-check quorum across all required shards so batch_get is all-or-nothing.
        needed_shards = sorted({self._route(k) for k in keys})
        for sid in needed_shards:
            if len(self._reachable_replicas(sid, "coord")) < self.quorum:
                return {"index": index, "op": "batch_get", "ok": False, "error": "QUORUM_UNAVAILABLE"}

        items: List[Dict[str, Any]] = []
        repaired_set: Set[str] = set()
        for k in keys:
            err, res = self._quorum_read_key(k, "coord", snapshot_seq, read_repair)
            if err is not None or res is None:
                return {"index": index, "op": "batch_get", "ok": False, "error": err}
            for nid in res.pop("repaired_replicas"):
                repaired_set.add(nid)
            items.append(res)

        return {
            "index": index,
            "op": "batch_get",
            "ok": True,
            "items": items,
            "repaired_replicas": sorted(repaired_set),
        }

    # ------------------------------------------------------------------
    # Cross-shard 2PC batch writes & explicit stepped 2PC
    # ------------------------------------------------------------------

    def _parse_writes_and_epochs(
        self,
        op_spec: Dict[str, Any],
    ) -> Tuple[Optional[str], Optional[Dict[int, List[Dict[str, Any]]]], Optional[Dict[int, int]], Optional[int]]:
        raw_writes = op_spec.get("writes")
        if not isinstance(raw_writes, list) or not raw_writes:
            return "INVALID_ARG", None, None, None

        dedup: Dict[str, Dict[str, Any]] = {}
        for item in raw_writes:
            if not isinstance(item, dict):
                return "INVALID_ARG", None, None, None
            action = item.get("action")
            key = item.get("key")
            if action not in ("put", "delete") or not isinstance(key, str) or not key:
                return "INVALID_ARG", None, None, None
            if action == "put" and "value" not in item:
                return "INVALID_ARG", None, None, None
            dedup[key] = {
                "key": key,
                "action": action,
                "value": None if action == "delete" else copy.deepcopy(item["value"]),
                "tombstone": action == "delete",
            }

        global_epoch = op_spec.get("epoch")
        if global_epoch is not None and (not _is_valid_int(global_epoch) or global_epoch < 1):
            return "INVALID_ARG", None, None, None

        per_shard_epochs: Dict[int, int] = {}
        raw_epochs = op_spec.get("epochs")
        if raw_epochs is not None:
            if not isinstance(raw_epochs, dict):
                return "INVALID_ARG", None, None, None
            for sk, ev in raw_epochs.items():
                try:
                    sid = int(sk)
                except (TypeError, ValueError):
                    return "INVALID_ARG", None, None, None
                if not (0 <= sid < self.num_shards) or not _is_valid_int(ev) or ev < 1:
                    return "INVALID_ARG", None, None, None
                per_shard_epochs[sid] = ev

        grouped: Dict[int, List[Dict[str, Any]]] = {}
        for key in sorted(dedup.keys()):
            sid = self._route(key)
            grouped.setdefault(sid, []).append(dedup[key])
        return None, grouped, per_shard_epochs, global_epoch

    def _run_phase1_prepare(
        self,
        tx_id: str,
        grouped: Dict[int, List[Dict[str, Any]]],
        per_shard_epochs: Dict[int, int],
        global_epoch: Optional[int],
        crash_point: Optional[str] = None,
        crash_target: Optional[str] = None,
    ) -> Tuple[Optional[str], Dict[int, Dict[str, Any]], List[str]]:
        """Execute 2PC Phase 1 across participating shards in ascending shard order.

        Returns (error_code_or_none, prepared_plan, crashed_nodes).
        """
        shard_ids = sorted(grouped.keys())
        prepared_plan: Dict[int, Dict[str, Any]] = {}
        mid_shard_cutoff = len(shard_ids) // 2 if len(shard_ids) >= 2 else 0

        for s_idx, sid in enumerate(shard_ids):
            shard = self.shards[sid]
            reachable = self._reachable_replicas(sid, "coord")
            max_promised = max((r.promised_epoch for r in reachable), default=0)

            explicit_ep = per_shard_epochs.get(sid, global_epoch)
            write_epoch = explicit_ep if explicit_ep is not None else (max_promised if reachable else shard.epoch)

            if reachable and write_epoch < max_promised:
                self._abort_prepared_shards(tx_id, prepared_plan, log_coord_decision=True)
                return "STALE_EPOCH", {}, []
            if explicit_ep is not None and reachable and write_epoch > max_promised:
                self._abort_prepared_shards(tx_id, prepared_plan, log_coord_decision=True)
                return "INVALID_EPOCH", {}, []
            if len(reachable) < self.quorum:
                self._abort_prepared_shards(tx_id, prepared_plan, log_coord_decision=True)
                return "QUORUM_UNAVAILABLE", {}, []

            for w in grouped[sid]:
                for rep in reachable:
                    if self._replica_has_conflict(rep, w["key"], tx_id):
                        self._abort_prepared_shards(tx_id, prepared_plan, log_coord_decision=True)
                        return "TX_CONFLICT", {}, []

            # Compute deterministic target versions across participating quorum
            shard_writes: List[Dict[str, Any]] = []
            for w in grouped[sid]:
                prev_ver = max((r.key_versions.get(w["key"], 0) for r in reachable), default=0)
                shard_writes.append(
                    {
                        "key": w["key"],
                        "action": w["action"],
                        "value": copy.deepcopy(w["value"]),
                        "tombstone": w["tombstone"],
                        "version": prev_ver + 1,
                    }
                )

            prep_rec = {
                "type": "PREPARE",
                "tx_id": tx_id,
                "shard": sid,
                "epoch": write_epoch,
                "writes": shard_writes,
            }

            # Crash point: torn_wal_prepare
            if crash_point == "torn_wal_prepare":
                if crash_target is not None:
                    target_matches = [r for r in reachable if r.node_id == crash_target]
                    if target_matches:
                        for rep in reachable:
                            rep.wal.append_record(prep_rec)
                            if rep.node_id == crash_target:
                                rep.wal.truncate_tail(5)
                            else:
                                rep.prepared[tx_id] = copy.deepcopy(prep_rec)
                        self._crash_node(crash_target)
                        self._crash_node("coord")
                        return "CRASHED", {}, sorted([crash_target, "coord"])
                elif s_idx == len(shard_ids) - 1:
                    crashed = ["coord"]
                    for rep in reachable:
                        rep.wal.append_record(prep_rec)
                        rep.wal.truncate_tail(5)
                        self._crash_node(rep.node_id)
                        crashed.append(rep.node_id)
                    self._crash_node("coord")
                    return "CRASHED", {}, sorted(crashed)

            # Crash point: mid_prepare (single-shard case: partial replicas)
            if crash_point == "mid_prepare" and len(shard_ids) == 1:
                rep_cutoff = max(1, len(reachable) // 2)
                for rep in reachable[:rep_cutoff]:
                    rep.wal.append_record(prep_rec)
                    rep.prepared[tx_id] = copy.deepcopy(prep_rec)
                self._crash_node("coord")
                return "CRASHED", {}, ["coord"]

            # Normal durable PREPARE on all reachable replicas
            for rep in reachable:
                rep.wal.append_record(prep_rec)
                rep.prepared[tx_id] = copy.deepcopy(prep_rec)

            prepared_plan[sid] = {
                "epoch": write_epoch,
                "writes": shard_writes,
                "prepared_replicas": [r.node_id for r in reachable],
            }

            # Crash point: mid_prepare (multi-shard case: stop after first half of shards)
            if crash_point == "mid_prepare" and len(shard_ids) >= 2 and (s_idx + 1) == mid_shard_cutoff:
                self._crash_node("coord")
                return "CRASHED", {}, ["coord"]

        return None, prepared_plan, []

    def _run_phase2_commit(
        self,
        index: int,
        op_name: str,
        tx_id: str,
        prepared_plan: Dict[int, Dict[str, Any]],
        crash_point: Optional[str] = None,
        crash_target: Optional[str] = None,
    ) -> Dict[str, Any]:
        shard_ids = sorted(prepared_plan.keys())
        crashed_nodes: List[str] = []

        if crash_point == "participant_crash_after_prepare":
            if crash_target is not None:
                target_id = crash_target
            else:
                last_sid = shard_ids[-1]
                target_id = prepared_plan[last_sid]["prepared_replicas"][-1]
            self._crash_node(target_id)
            crashed_nodes.append(target_id)

        if crash_point == "after_prepare_before_decision":
            self._crash_node("coord")
            return {
                "index": index,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": crash_point,
                "crashed_nodes": ["coord"],
            }

        # Coordinator decision point
        cseq = self.coord.next_commit_seq
        dec_rec = {
            "type": "DECISION",
            "decision": "COMMIT",
            "tx_id": tx_id,
            "commit_seq": cseq,
            "shards": {
                str(sid): {
                    "epoch": prepared_plan[sid]["epoch"],
                    "writes": copy.deepcopy(prepared_plan[sid]["writes"]),
                }
                for sid in shard_ids
            },
        }

        if crash_point == "torn_wal_decision":
            self.coord.wal.append_record(dec_rec)
            self.coord.wal.truncate_tail(5)
            self._crash_node("coord")
            return {
                "index": index,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": crash_point,
                "crashed_nodes": ["coord"],
            }

        self.coord.wal.append_record(dec_rec)
        self.coord.decisions[tx_id] = dec_rec
        self.coord.commit_seq = cseq
        self.coord.next_commit_seq = cseq + 1
        self.coord.active_prepared.pop(tx_id, None)

        if crash_point == "after_decision_before_apply":
            self._crash_node("coord")
            return {
                "index": index,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": crash_point,
                "crashed_nodes": ["coord"],
            }

        # Phase 2: Apply COMMIT across shards
        apply_shard_cutoff = len(shard_ids) // 2 if (crash_point == "mid_apply" and len(shard_ids) >= 2) else len(shard_ids)
        all_quorum_applied = True
        applied_items: List[Dict[str, Any]] = []

        for s_idx, sid in enumerate(shard_ids):
            if crash_point == "mid_apply" and len(shard_ids) >= 2 and s_idx >= apply_shard_cutoff:
                self._crash_node("coord")
                return {
                    "index": index,
                    "op": op_name,
                    "ok": False,
                    "tx_id": tx_id,
                    "error": "CRASHED",
                    "crash_point": crash_point,
                    "crashed_nodes": ["coord"],
                }

            plan = prepared_plan[sid]
            prepared_set = set(plan["prepared_replicas"])
            targets = [r for r in self._reachable_replicas(sid, "coord") if r.node_id in prepared_set]

            if crash_point == "mid_apply" and len(shard_ids) == 1:
                rep_cutoff = max(1, len(targets) // 2)
                for rep in targets[:rep_cutoff]:
                    self._apply_commit_to_replica(rep, tx_id, plan["epoch"], cseq, plan["writes"])
                self._crash_node("coord")
                return {
                    "index": index,
                    "op": op_name,
                    "ok": False,
                    "tx_id": tx_id,
                    "error": "CRASHED",
                    "crash_point": crash_point,
                    "crashed_nodes": ["coord"],
                }

            applied_count = 0
            for rep in targets:
                self._apply_commit_to_replica(rep, tx_id, plan["epoch"], cseq, plan["writes"])
                applied_count += 1
            if applied_count < self.quorum:
                all_quorum_applied = False

            for w in plan["writes"]:
                applied_items.append(
                    {
                        "key": w["key"],
                        "shard": sid,
                        "action": w["action"],
                        "version": w["version"],
                        "epoch": plan["epoch"],
                    }
                )

        if all_quorum_applied:
            self.coord.wal.append_record({"type": "TX_COMPLETE", "tx_id": tx_id})
            self.coord.completed.add(tx_id)

        out: Dict[str, Any] = {
            "index": index,
            "op": op_name,
            "ok": True,
            "tx_id": tx_id,
            "commit_seq": cseq,
            "shards": shard_ids,
            "applied": applied_items,
        }
        if crashed_nodes:
            out["crashed_nodes"] = sorted(crashed_nodes)
        return out

    def _op_batch_write(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = op_spec.get("tx_id")
        if tx_id is None:
            tx_id = f"tx-{index}"
        elif not isinstance(tx_id, str) or not tx_id:
            return {"index": index, "op": "batch_write", "ok": False, "error": "INVALID_ARG"}

        crash_point = op_spec.get("crash_point")
        if crash_point is not None and crash_point not in VALID_BATCH_CRASH_POINTS:
            return {"index": index, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "INVALID_ARG"}

        crash_target = op_spec.get("crash_target")
        if crash_target is not None:
            if not isinstance(crash_target, str) or crash_target not in self.nodes_by_id or crash_target == "coord":
                return {"index": index, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "INVALID_ARG"}

        err, grouped, per_shard_epochs, global_epoch = self._parse_writes_and_epochs(op_spec)
        if err is not None or grouped is None or per_shard_epochs is None:
            return {"index": index, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": err}

        if self.coord.crashed:
            return {"index": index, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "COORDINATOR_DOWN"}
        if tx_id in self.coord.decisions or tx_id in self.coord.active_prepared:
            return {"index": index, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "DUPLICATE_TX"}

        if crash_target is not None:
            target_rep = self.nodes_by_id[crash_target]
            if target_rep.shard not in grouped or not self._can_communicate("coord", crash_target):
                return {"index": index, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "INVALID_ARG"}

        p1_err, prepared_plan, p1_crashed = self._run_phase1_prepare(
            tx_id=tx_id,
            grouped=grouped,
            per_shard_epochs=per_shard_epochs,
            global_epoch=global_epoch,
            crash_point=crash_point,
            crash_target=crash_target,
        )
        if p1_err is not None:
            res: Dict[str, Any] = {
                "index": index,
                "op": "batch_write",
                "ok": False,
                "tx_id": tx_id,
                "error": p1_err,
            }
            if p1_err == "CRASHED":
                res["crash_point"] = crash_point
                res["crashed_nodes"] = p1_crashed
            return res

        return self._run_phase2_commit(
            index=index,
            op_name="batch_write",
            tx_id=tx_id,
            prepared_plan=prepared_plan,
            crash_point=crash_point,
            crash_target=crash_target,
        )

    def _op_prepare_tx(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = op_spec.get("tx_id")
        if not isinstance(tx_id, str) or not tx_id:
            return {"index": index, "op": "prepare_tx", "ok": False, "error": "INVALID_ARG"}

        err, grouped, per_shard_epochs, global_epoch = self._parse_writes_and_epochs(op_spec)
        if err is not None or grouped is None or per_shard_epochs is None:
            return {"index": index, "op": "prepare_tx", "ok": False, "tx_id": tx_id, "error": err}

        if self.coord.crashed:
            return {"index": index, "op": "prepare_tx", "ok": False, "tx_id": tx_id, "error": "COORDINATOR_DOWN"}
        if tx_id in self.coord.decisions or tx_id in self.coord.active_prepared:
            return {"index": index, "op": "prepare_tx", "ok": False, "tx_id": tx_id, "error": "DUPLICATE_TX"}

        p1_err, prepared_plan, _ = self._run_phase1_prepare(
            tx_id=tx_id,
            grouped=grouped,
            per_shard_epochs=per_shard_epochs,
            global_epoch=global_epoch,
        )
        if p1_err is not None:
            return {"index": index, "op": "prepare_tx", "ok": False, "tx_id": tx_id, "error": p1_err}

        self.coord.active_prepared[tx_id] = prepared_plan
        locked_keys = sorted(
            w["key"] for sid in prepared_plan for w in prepared_plan[sid]["writes"]
        )
        return {
            "index": index,
            "op": "prepare_tx",
            "ok": True,
            "tx_id": tx_id,
            "shards": sorted(prepared_plan.keys()),
            "locked_keys": locked_keys,
        }

    def _op_commit_tx(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = op_spec.get("tx_id")
        if not isinstance(tx_id, str) or not tx_id:
            return {"index": index, "op": "commit_tx", "ok": False, "error": "INVALID_ARG"}

        crash_point = op_spec.get("crash_point")
        if crash_point is not None and crash_point not in VALID_COMMIT_CRASH_POINTS:
            return {"index": index, "op": "commit_tx", "ok": False, "tx_id": tx_id, "error": "INVALID_ARG"}

        if self.coord.crashed:
            return {"index": index, "op": "commit_tx", "ok": False, "tx_id": tx_id, "error": "COORDINATOR_DOWN"}

        if tx_id not in self.coord.active_prepared:
            dec = self.coord.decisions.get(tx_id)
            if dec is not None:
                code = "TX_ALREADY_COMMITTED" if dec.get("decision") == "COMMIT" else "TX_ALREADY_ABORTED"
                return {"index": index, "op": "commit_tx", "ok": False, "tx_id": tx_id, "error": code}
            return {"index": index, "op": "commit_tx", "ok": False, "tx_id": tx_id, "error": "TX_NOT_FOUND"}

        prepared_plan = self.coord.active_prepared[tx_id]
        return self._run_phase2_commit(
            index=index,
            op_name="commit_tx",
            tx_id=tx_id,
            prepared_plan=prepared_plan,
            crash_point=crash_point,
        )

    def _op_abort_tx(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = op_spec.get("tx_id")
        if not isinstance(tx_id, str) or not tx_id:
            return {"index": index, "op": "abort_tx", "ok": False, "error": "INVALID_ARG"}

        if self.coord.crashed:
            return {"index": index, "op": "abort_tx", "ok": False, "tx_id": tx_id, "error": "COORDINATOR_DOWN"}

        if tx_id not in self.coord.active_prepared:
            dec = self.coord.decisions.get(tx_id)
            if dec is not None:
                code = "TX_ALREADY_COMMITTED" if dec.get("decision") == "COMMIT" else "TX_ALREADY_ABORTED"
                return {"index": index, "op": "abort_tx", "ok": False, "tx_id": tx_id, "error": code}
            return {"index": index, "op": "abort_tx", "ok": False, "tx_id": tx_id, "error": "TX_NOT_FOUND"}

        prepared_plan = self.coord.active_prepared.pop(tx_id)
        self._abort_prepared_shards(tx_id, prepared_plan, log_coord_decision=True)
        released_keys = sorted(
            w["key"] for sid in prepared_plan for w in prepared_plan[sid]["writes"]
        )
        return {
            "index": index,
            "op": "abort_tx",
            "ok": True,
            "tx_id": tx_id,
            "shards": sorted(prepared_plan.keys()),
            "released_keys": released_keys,
        }

    # ------------------------------------------------------------------
    # Fault injection, crash recovery, partition & epoch election
    # ------------------------------------------------------------------

    def _op_crash(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        nodes = op_spec.get("nodes")
        if (
            not isinstance(nodes, list)
            or not nodes
            or not all(isinstance(n, str) and n in self.nodes_by_id for n in nodes)
        ):
            return {"index": index, "op": "crash", "ok": False, "error": "INVALID_ARG"}

        unique_nodes = sorted(set(nodes))
        for nid in unique_nodes:
            self._crash_node(nid)
        return {"index": index, "op": "crash", "ok": True, "crashed_nodes": unique_nodes}

    def _op_corrupt_wal(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        node_id = op_spec.get("node")
        mode = op_spec.get("mode", "truncate_tail")
        if not isinstance(node_id, str) or node_id not in self.nodes_by_id:
            return {"index": index, "op": "corrupt_wal", "ok": False, "error": "INVALID_ARG"}
        if mode not in ("truncate_tail", "flip_byte"):
            return {"index": index, "op": "corrupt_wal", "ok": False, "error": "INVALID_ARG"}

        default_bytes = 4 if mode == "truncate_tail" else 1
        num_bytes = op_spec.get("bytes", default_bytes)
        if not _is_valid_int(num_bytes) or num_bytes < 1:
            return {"index": index, "op": "corrupt_wal", "ok": False, "error": "INVALID_ARG"}

        wal = self.nodes_by_id[node_id].wal
        had_bytes = len(wal.raw) > 0
        if mode == "truncate_tail":
            wal.truncate_tail(num_bytes)
        else:
            wal.corrupt_tail_byte(num_bytes)
        return {
            "index": index,
            "op": "corrupt_wal",
            "ok": True,
            "node": node_id,
            "mode": mode,
            "corrupted": had_bytes,
        }

    def _op_recover(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        req_nodes = op_spec.get("nodes")
        if req_nodes is not None:
            if (
                not isinstance(req_nodes, list)
                or not all(isinstance(n, str) and n in self.nodes_by_id for n in req_nodes)
            ):
                return {"index": index, "op": "recover", "ok": False, "error": "INVALID_ARG"}
            candidate_nodes = sorted(set(req_nodes))
        else:
            candidate_nodes = sorted(nid for nid, obj in self.nodes_by_id.items() if obj.crashed)

        recovered_nodes: List[str] = []
        torn_discarded = 0

        # Restart coordinator first if in candidate_nodes, then replicas
        ordered_candidates = (["coord"] if "coord" in candidate_nodes else []) + [
            n for n in candidate_nodes if n != "coord"
        ]
        for nid in ordered_candidates:
            if self._is_crashed(nid):
                torn_discarded += self._replay_node_wal(nid)
                recovered_nodes.append(nid)

        rolled_forward: Set[str] = set()
        rolled_back: Set[str] = set()

        if not self.coord.crashed:
            # 1. Drive any uncompleted COMMIT decisions to reachable replicas
            pending_commits = sorted(
                (
                    (int(dec["commit_seq"]), tx_id, dec)
                    for tx_id, dec in self.coord.decisions.items()
                    if dec.get("decision") == "COMMIT" and tx_id not in self.coord.completed
                ),
                key=lambda item: item[0],
            )
            for cseq, tx_id, dec in pending_commits:
                all_quorum_done = True
                for sid_str in sorted(dec["shards"].keys(), key=lambda x: int(x)):
                    sid = int(sid_str)
                    sinfo = dec["shards"][sid_str]
                    ep = int(sinfo["epoch"])
                    writes = sinfo["writes"]
                    reachable = self._reachable_replicas(sid, "coord")
                    applied_replicas = 0
                    for rep in reachable:
                        did_apply = self._apply_commit_to_replica(rep, tx_id, ep, cseq, writes)
                        if did_apply:
                            rolled_forward.add(tx_id)
                        # Count replica as having this tx applied if all entries exist in store
                        has_all = all(
                            (ep, int(w["version"])) in rep.store.get(w["key"], {})
                            for w in writes
                        )
                        if has_all:
                            applied_replicas += 1
                    if applied_replicas < self.quorum:
                        all_quorum_done = False
                if all_quorum_done:
                    self.coord.wal.append_record({"type": "TX_COMPLETE", "tx_id": tx_id})
                    self.coord.completed.add(tx_id)

            # 2. Resolve any remaining in-doubt PREPARE records on reachable live replicas
            for shard in self.shards:
                for rep in self._reachable_replicas(shard.shard_id, "coord"):
                    for tx_id in sorted(list(rep.prepared.keys())):
                        dec = self.coord.decisions.get(tx_id)
                        if dec is not None and dec.get("decision") == "COMMIT":
                            sinfo = dec["shards"].get(str(shard.shard_id))
                            if sinfo is not None:
                                self._apply_commit_to_replica(
                                    rep,
                                    tx_id,
                                    int(sinfo["epoch"]),
                                    int(dec["commit_seq"]),
                                    sinfo["writes"],
                                )
                                rolled_forward.add(tx_id)
                            else:
                                self._apply_abort_to_replica(rep, tx_id)
                                rolled_back.add(tx_id)
                        elif dec is not None and dec.get("decision") == "ABORT":
                            self._apply_abort_to_replica(rep, tx_id)
                            rolled_back.add(tx_id)
                        elif tx_id not in self.coord.active_prepared:
                            # Presumed Abort: coordinator has no COMMIT and tx is not active
                            abort_dec = {"type": "DECISION", "decision": "ABORT", "tx_id": tx_id}
                            self.coord.wal.append_record(abort_dec)
                            self.coord.decisions[tx_id] = abort_dec
                            self._apply_abort_to_replica(rep, tx_id)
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
        isolated = op_spec.get("isolated")
        groups = op_spec.get("groups")
        if (isolated is None) == (groups is None):
            return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}

        new_parts = {nid: 0 for nid in self.nodes_by_id}
        if isolated is not None:
            if (
                not isinstance(isolated, list)
                or not isolated
                or not all(isinstance(n, str) and n in self.nodes_by_id for n in isolated)
            ):
                return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}
            for nid in isolated:
                new_parts[nid] = 1
        else:
            if not isinstance(groups, list) or not groups:
                return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}
            seen: Set[str] = set()
            for g_idx, grp in enumerate(groups):
                if not isinstance(grp, list) or not grp:
                    return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}
                for nid in grp:
                    if not isinstance(nid, str) or nid not in self.nodes_by_id or nid in seen:
                        return {"index": index, "op": "partition", "ok": False, "error": "INVALID_ARG"}
                    seen.add(nid)
                    new_parts[nid] = g_idx

        self.partitions = new_parts
        grouped_out: Dict[int, List[str]] = {}
        for nid, gid in self.partitions.items():
            grouped_out.setdefault(gid, []).append(nid)
        canonical_groups = sorted((sorted(members) for members in grouped_out.values()), key=lambda g: g[0])
        return {"index": index, "op": "partition", "ok": True, "groups": canonical_groups}

    def _op_heal(self, index: int, _op_spec: Dict[str, Any]) -> Dict[str, Any]:
        for nid in self.partitions:
            self.partitions[nid] = 0
        return {"index": index, "op": "heal", "ok": True}

    def _op_elect_leader(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        shard_id = op_spec.get("shard")
        rep_id = op_spec.get("replica")
        req_epoch = op_spec.get("epoch")

        if (
            not _is_valid_int(shard_id)
            or not _is_valid_int(rep_id)
            or not (0 <= shard_id < self.num_shards)
            or not (0 <= rep_id < self.replication_factor)
        ):
            return {"index": index, "op": "elect_leader", "ok": False, "error": "INVALID_ARG"}
        if req_epoch is not None and (not _is_valid_int(req_epoch) or req_epoch < 1):
            return {"index": index, "op": "elect_leader", "ok": False, "error": "INVALID_ARG"}

        shard = self.shards[shard_id]
        cand = shard.replicas[rep_id]
        if cand.crashed:
            return {"index": index, "op": "elect_leader", "ok": False, "shard": shard_id, "error": "NODE_DOWN"}

        reachable = self._reachable_replicas(shard_id, cand.node_id)
        if len(reachable) < self.quorum:
            return {"index": index, "op": "elect_leader", "ok": False, "shard": shard_id, "error": "QUORUM_UNAVAILABLE"}

        max_promised = max(r.promised_epoch for r in reachable)
        if req_epoch is not None:
            if req_epoch <= max_promised:
                return {"index": index, "op": "elect_leader", "ok": False, "shard": shard_id, "error": "STALE_EPOCH"}
            new_epoch = req_epoch
        else:
            new_epoch = max_promised + 1

        for rep in reachable:
            rep.promised_epoch = new_epoch
            rep.wal.append_record(
                {"type": "EPOCH", "shard": shard_id, "epoch": new_epoch, "leader": rep_id}
            )

        # Synchronize committed history across the election quorum so the new leader is up-to-date.
        all_keys: Set[str] = set()
        for rep in reachable:
            all_keys.update(rep.store.keys())
        for key in sorted(all_keys):
            union: Dict[Tuple[int, int], VersionEntry] = {}
            for rep in reachable:
                for vk, entry in rep.store.get(key, {}).items():
                    union[vk] = entry
            sorted_vks = sorted(union.keys())
            for rep in reachable:
                r_vers = rep.store.get(key, {})
                for vk in sorted_vks:
                    if vk not in r_vers:
                        e = union[vk]
                        rep.wal.append_record(
                            {
                                "type": "REPAIR",
                                "shard": shard_id,
                                "key": key,
                                "epoch": e.epoch,
                                "version": e.version,
                                "commit_seq": e.commit_seq,
                                "value": copy.deepcopy(e.value),
                                "tombstone": e.tombstone,
                            }
                        )
                        self._apply_entry(rep, key, e)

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
        shard_id = op_spec.get("shard")
        rep_id = op_spec.get("replica")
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

        locks = sorted({w["key"] for prep in rep.prepared.values() for w in prep["writes"]})
        keys_out: Dict[str, Any] = {}
        for k in sorted(rep.store.keys()):
            e = self._latest_entry(rep, k)
            if e is not None:
                keys_out[k] = {
                    "value": copy.deepcopy(e.value),
                    "tombstone": e.tombstone,
                    "version": e.version,
                    "epoch": e.epoch,
                    "commit_seq": e.commit_seq,
                }
        return {
            "index": index,
            "op": "inspect_replica",
            "ok": True,
            "node": rep.node_id,
            "crashed": False,
            "promised_epoch": rep.promised_epoch,
            "active_locks": locks,
            "keys": keys_out,
        }

    # ------------------------------------------------------------------
    # Final state summary
    # ------------------------------------------------------------------

    def build_final_state(self) -> Dict[str, Any]:
        shards_out: Dict[str, Any] = {}
        for shard in self.shards:
            live_reps = [r for r in shard.replicas if not r.crashed]
            active_locks = sorted(
                {w["key"] for r in live_reps for prep in r.prepared.values() for w in prep["writes"]}
            )
            best_by_key: Dict[str, VersionEntry] = {}
            for rep in live_reps:
                for k in rep.store:
                    le = self._latest_entry(rep, k)
                    if le is None:
                        continue
                    prev = best_by_key.get(k)
                    if prev is None or (le.epoch, le.version) > (prev.epoch, prev.version):
                        best_by_key[k] = le

            committed = {
                k: {
                    "value": copy.deepcopy(e.value),
                    "version": e.version,
                    "epoch": e.epoch,
                    "commit_seq": e.commit_seq,
                }
                for k, e in sorted(best_by_key.items())
                if not e.tombstone
            }
            shards_out[str(shard.shard_id)] = {
                "epoch": shard.epoch,
                "leader": shard.leader,
                "active_locks": active_locks,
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
