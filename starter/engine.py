from __future__ import annotations

"""Sharded Replicated Key-Value Storage Engine (Starter Skeleton).

Implemented baseline:
- Deterministic shard routing (`route_key`), single-shard un-replicated
  `put`/`get`/`delete`, basic `inspect_replica`, `run(workload)` API & CLI.

Missing features to implement (see task.md / instruction.md):
1. Atomic Cross-Shard Batch Writes (2PC over Durable Framed CRC32 WAL)
2. Crash-Point Injection, Torn WAL Recovery & Idempotent Replay
3. Multi-Replica Quorum Writes/Reads, Versioned Tombstones & Read-Repair
4. Network Partitions & Epoch Fencing (Split-Brain Protection)
5. Snapshot Isolation (`snapshot_seq`), `batch_get`, & Lock Conflict Handling
"""

import copy
from dataclasses import dataclass, field
import json
import struct
import sys
from typing import Any, Dict, List, Optional, Tuple
import zlib

WAL_MAGIC = b"WAL1"
WAL_HEADER_FMT = ">4sII"
WAL_HEADER_SIZE = struct.calcsize(WAL_HEADER_FMT)

UNIMPLEMENTED_OPS = {
    "batch_write",
    "batch_get",
    "prepare_tx",
    "commit_tx",
    "abort_tx",
    "crash",
    "corrupt_wal",
    "recover",
    "partition",
    "heal",
    "elect_leader",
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
    """Simulated byte-addressable persistent Write-Ahead Log.

    TODO: Implement full CRC32 verification and torn-tail truncation during
    recovery replay so truncated or bit-flipped trailing frames are safely
    discarded without losing earlier valid records.
    """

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

    def read_records_naive(self) -> List[Dict[str, Any]]:
        """Placeholder reader (no CRC32 check or torn-tail truncation)."""
        records: List[Dict[str, Any]] = []
        offset = 0
        while offset + WAL_HEADER_SIZE <= len(self.raw):
            _magic, length, _crc = struct.unpack(
                WAL_HEADER_FMT,
                bytes(self.raw[offset : offset + WAL_HEADER_SIZE]),
            )
            payload = bytes(self.raw[offset + WAL_HEADER_SIZE : offset + WAL_HEADER_SIZE + length])
            records.append(json.loads(payload.decode("utf-8")))
            offset += WAL_HEADER_SIZE + length
        return records


@dataclass
class ReplicaState:
    shard: int
    replica: int
    node_id: str
    wal: VirtualDiskWAL = field(default_factory=VirtualDiskWAL)
    crashed: bool = False
    promised_epoch: int = 1
    # Starter only stores latest live entry per key on replica 0.
    store: Dict[str, VersionEntry] = field(default_factory=dict)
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
    completed: set = field(default_factory=set)
    active_prepared: Dict[str, Dict[str, Any]] = field(default_factory=dict)


class StorageCluster:
    """Starter skeleton supporting only single-shard un-replicated put/get/delete."""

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
        for s in range(num_shards):
            reps: List[ReplicaState] = []
            for r in range(replication_factor):
                nid = f"s{s}-r{r}"
                reps.append(ReplicaState(shard=s, replica=r, node_id=nid))
                self.partitions[nid] = 0
            self.shards.append(ShardState(shard_id=s, epoch=1, leader=0, replicas=reps))

    def _route(self, key: str) -> int:
        return route_key(key, self.num_shards, self.key_shards)

    def execute(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        op = op_spec.get("op")
        if not isinstance(op, str):
            return {"index": index, "op": str(op), "ok": False, "error": "INVALID_ARG"}
        if op == "put":
            return self._op_put(index, op_spec)
        if op == "delete":
            return self._op_delete(index, op_spec)
        if op == "get":
            return self._op_get(index, op_spec)
        if op == "inspect_replica":
            return self._op_inspect_replica(index, op_spec)
        if op in UNIMPLEMENTED_OPS:
            return {"index": index, "op": op, "ok": False, "error": "NOT_IMPLEMENTED"}
        return {"index": index, "op": op, "ok": False, "error": "UNKNOWN_OP"}

    def _op_put(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        key = op_spec.get("key")
        if not isinstance(key, str) or not key or "value" not in op_spec:
            return {"index": index, "op": "put", "ok": False, "error": "INVALID_ARG"}
        value = copy.deepcopy(op_spec["value"])
        shard_id = self._route(key)
        shard = self.shards[shard_id]
        primary = shard.replicas[0]

        new_ver = primary.key_versions.get(key, 0) + 1
        cseq = self.coord.next_commit_seq
        self.coord.commit_seq = cseq
        self.coord.next_commit_seq = cseq + 1
        primary.key_versions[key] = new_ver
        primary.store[key] = VersionEntry(shard.epoch, new_ver, cseq, value, False)
        return {
            "index": index, "op": "put", "ok": True, "key": key, "shard": shard_id,
            "version": new_ver, "epoch": shard.epoch, "commit_seq": cseq,
            "written_replicas": [primary.node_id],
        }

    def _op_delete(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        key = op_spec.get("key")
        if not isinstance(key, str) or not key:
            return {"index": index, "op": "delete", "ok": False, "error": "INVALID_ARG"}
        shard_id = self._route(key)
        shard = self.shards[shard_id]
        primary = shard.replicas[0]

        existed = key in primary.store and not primary.store[key].tombstone
        new_ver = primary.key_versions.get(key, 0) + 1
        cseq = self.coord.next_commit_seq
        self.coord.commit_seq = cseq
        self.coord.next_commit_seq = cseq + 1
        primary.key_versions[key] = new_ver
        # Starter limitation: removes key instead of persisting a versioned tombstone.
        primary.store.pop(key, None)
        return {
            "index": index, "op": "delete", "ok": True, "key": key, "shard": shard_id,
            "existed": existed, "version": new_ver, "epoch": shard.epoch,
            "commit_seq": cseq, "written_replicas": [primary.node_id],
        }

    def _op_get(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        key = op_spec.get("key")
        if not isinstance(key, str) or not key:
            return {"index": index, "op": "get", "ok": False, "error": "INVALID_ARG"}
        if op_spec.get("snapshot_seq") is not None:
            return {"index": index, "op": "get", "ok": False, "error": "NOT_IMPLEMENTED"}

        shard_id = self._route(key)
        entry = self.shards[shard_id].replicas[0].store.get(key)
        if entry is None or entry.tombstone:
            return {
                "index": index, "op": "get", "ok": True, "key": key, "shard": shard_id,
                "found": False, "value": None, "version": None, "epoch": None,
                "commit_seq": None, "repaired_replicas": [],
            }
        return {
            "index": index, "op": "get", "ok": True, "key": key, "shard": shard_id,
            "found": True, "value": copy.deepcopy(entry.value), "version": entry.version,
            "epoch": entry.epoch, "commit_seq": entry.commit_seq, "repaired_replicas": [],
        }

    def _op_inspect_replica(self, index: int, op_spec: Dict[str, Any]) -> Dict[str, Any]:
        shard_id, rep_id = op_spec.get("shard"), op_spec.get("replica")
        if (
            not _is_valid_int(shard_id) or not _is_valid_int(rep_id)
            or not (0 <= shard_id < self.num_shards)
            or not (0 <= rep_id < self.replication_factor)
        ):
            return {"index": index, "op": "inspect_replica", "ok": False, "error": "INVALID_ARG"}

        rep = self.shards[shard_id].replicas[rep_id]
        keys_out = {
            k: {
                "value": copy.deepcopy(e.value), "tombstone": e.tombstone,
                "version": e.version, "epoch": e.epoch, "commit_seq": e.commit_seq,
            }
            for k, e in sorted(rep.store.items())
        }
        return {
            "index": index, "op": "inspect_replica", "ok": True, "node": rep.node_id,
            "crashed": rep.crashed, "promised_epoch": rep.promised_epoch,
            "active_locks": [], "keys": keys_out,
        }

    def build_final_state(self) -> Dict[str, Any]:
        shards_out: Dict[str, Any] = {}
        for shard in self.shards:
            committed = {
                k: {
                    "value": copy.deepcopy(e.value), "version": e.version,
                    "epoch": e.epoch, "commit_seq": e.commit_seq,
                }
                for k, e in sorted(shard.replicas[0].store.items())
                if not e.tombstone
            }
            shards_out[str(shard.shard_id)] = {
                "epoch": shard.epoch, "leader": shard.leader,
                "active_locks": [], "committed_keys": committed,
            }
        return {"commit_seq": self.coord.commit_seq, "shards": shards_out}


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
