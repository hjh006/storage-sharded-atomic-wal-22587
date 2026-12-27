from __future__ import annotations

"""42 Deterministic Benchmark Cases for storage-sharded-atomic-wal-22587.

Breakdown (60.0 automated points total):
- 16 core cases   (2.25 pts each = 36.0 pts)
- 20 edge cases   (0.70 pts each = 14.0 pts)
-  6 legacy cases (2x2.0 + 4x1.5 = 10.0 pts)
"""

from dataclasses import dataclass
import random
from typing import Any, Dict, List, Optional


@dataclass(frozen=True)
class CaseSpec:
    case_id: str
    group: str
    feature_area: str
    title: str
    workload: Dict[str, Any]


def _cfg(num_shards: int = 3, rf: int = 3, key_shards: Optional[Dict[str, int]] = None) -> Dict[str, Any]:
    default_ks = {
        "k0": 0,
        "k0b": 0,
        "k1": 1 % num_shards,
        "k1b": 1 % num_shards,
        "k2": 2 % num_shards,
        "k2b": 2 % num_shards,
        "k3": 3 % num_shards,
    }
    if key_shards is not None:
        default_ks = key_shards
    return {
        "num_shards": num_shards,
        "replication_factor": rf,
        "key_shards": default_ks,
    }


def _build_seeded_stress_workload() -> Dict[str, Any]:
    rng = random.Random(22587)
    keys = ["acct0", "acct1", "acct2", "acct3"]
    cfg = {
        "num_shards": 4,
        "replication_factor": 3,
        "key_shards": {"acct0": 0, "acct1": 1, "acct2": 2, "acct3": 3, "temp_del": 2},
    }
    ops: List[Dict[str, Any]] = [
        {
            "op": "batch_write",
            "tx_id": "seed-init",
            "writes": [{"action": "put", "key": k, "value": 200} for k in keys],
        }
    ]
    bal = {k: 200 for k in keys}
    cps = [
        None,
        None,
        "mid_prepare",
        "torn_wal_prepare",
        "after_prepare_before_decision",
        "torn_wal_decision",
        "after_decision_before_apply",
        "mid_apply",
        "participant_crash_after_prepare",
    ]
    for step in range(18):
        if step == 5:
            ops.append({"op": "partition", "isolated": ["s0-r0"]})
            ops.append({"op": "elect_leader", "shard": 0, "replica": 1})
            ops.append({"op": "put", "key": "acct0", "value": 9999, "via_replica": 0})
            ops.append({"op": "heal"})
            ops.append({"op": "put", "key": "acct0", "value": 8888, "via_replica": 0})
        if step == 11:
            ops.append({"op": "crash", "nodes": ["s2-r2"]})
            ops.append({"op": "put", "key": "temp_del", "value": "ephemeral"})
            ops.append({"op": "delete", "key": "temp_del"})
            ops.append({"op": "recover", "nodes": ["s2-r2"]})
            ops.append({"op": "get", "key": "temp_del"})

        src, dst = rng.sample(keys, 2)
        amt = rng.randint(1, 20)
        cp = rng.choice(cps)
        tx: Dict[str, Any] = {
            "op": "batch_write",
            "tx_id": f"stress-{step}",
            "writes": [
                {"action": "put", "key": src, "value": bal[src] - amt},
                {"action": "put", "key": dst, "value": bal[dst] + amt},
            ],
        }
        if cp is not None:
            tx["crash_point"] = cp
        ops.append(tx)
        if cp is not None:
            ops.append({"op": "recover"})
        if cp in (None, "after_decision_before_apply", "mid_apply", "participant_crash_after_prepare"):
            bal[src] -= amt
            bal[dst] += amt

    ops.append({"op": "batch_get", "keys": keys})
    return {"config": cfg, "operations": ops}


def build_cases() -> List[CaseSpec]:
    cases: List[CaseSpec] = [
        # ===================================================================
        # CORE CASES (16 x 2.25 = 36.0 pts)
        # ===================================================================
        CaseSpec(
            case_id="core_2pc_atomic_multi_shard_commit",
            group="core",
            feature_area="2pc_atomic",
            title="Atomic 4-shard batch_write with mixed puts and deletes",
            workload={
                "config": _cfg(num_shards=4, rf=3),
                "operations": [
                    {"op": "put", "key": "k3", "value": "to_delete"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-4shard",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "v0"},
                            {"action": "put", "key": "k1", "value": {"nested": [1, 2]}},
                            {"action": "put", "key": "k2", "value": True},
                            {"action": "delete", "key": "k3"},
                        ],
                    },
                    {"op": "batch_get", "keys": ["k0", "k1", "k2", "k3"]},
                    {"op": "inspect_replica", "shard": 3, "replica": 1},
                ],
            },
        ),
        CaseSpec(
            case_id="core_2pc_crash_mid_prepare_aborts",
            group="core",
            feature_area="crash_recovery",
            title="Mid-prepare crash across 3 shards aborts atomically and releases locks",
            workload={
                "config": _cfg(num_shards=3, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "orig0"},
                    {"op": "put", "key": "k1", "value": "orig1"},
                    {"op": "put", "key": "k2", "value": "orig2"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-midprep",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "new0"},
                            {"action": "put", "key": "k1", "value": "new1"},
                            {"action": "put", "key": "k2", "value": "new2"},
                        ],
                        "crash_point": "mid_prepare",
                    },
                    {"op": "inspect_replica", "shard": 0, "replica": 0},
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1", "k2"]},
                    {"op": "put", "key": "k0", "value": "unlocked0"},
                ],
            },
        ),
        CaseSpec(
            case_id="core_2pc_crash_after_prepare_before_decision",
            group="core",
            feature_area="crash_recovery",
            title="Coordinator crash after all shards prepare triggers Presumed Abort",
            workload={
                "config": _cfg(num_shards=3, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": 10},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-postprep",
                        "writes": [
                            {"action": "put", "key": "k0", "value": 99},
                            {"action": "put", "key": "k1", "value": 88},
                            {"action": "put", "key": "k2", "value": 77},
                        ],
                        "crash_point": "after_prepare_before_decision",
                    },
                    {"op": "put", "key": "k0", "value": "while_down"},
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1", "k2"]},
                    {"op": "put", "key": "k1", "value": "clean_after_abort"},
                ],
            },
        ),
        CaseSpec(
            case_id="core_2pc_crash_torn_wal_prepare",
            group="core",
            feature_area="wal_checksum",
            title="Torn WAL frame during Phase 1 prepare is truncated and tx aborts",
            workload={
                "config": _cfg(num_shards=3, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "safe0"},
                    {"op": "put", "key": "k2", "value": "safe2"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-torn-p1",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "bad0"},
                            {"action": "put", "key": "k1", "value": "bad1"},
                            {"action": "put", "key": "k2", "value": "bad2"},
                        ],
                        "crash_point": "torn_wal_prepare",
                    },
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1", "k2"]},
                    {"op": "inspect_replica", "shard": 2, "replica": 0},
                ],
            },
        ),
        CaseSpec(
            case_id="core_2pc_crash_torn_wal_decision",
            group="core",
            feature_area="wal_checksum",
            title="Torn coordinator DECISION=COMMIT frame discarded by CRC32 causing abort",
            workload={
                "config": _cfg(num_shards=3, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "prior0"},
                    {"op": "put", "key": "k1", "value": "prior1"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-torn-dec",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "corrupt0"},
                            {"action": "put", "key": "k1", "value": "corrupt1"},
                        ],
                        "crash_point": "torn_wal_decision",
                    },
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                    {"op": "put", "key": "k0", "value": "next0"},
                ],
            },
        ),
        CaseSpec(
            case_id="core_2pc_crash_after_decision_before_apply",
            group="core",
            feature_area="crash_recovery",
            title="Coordinator crash after durable COMMIT decision rolls forward atomically",
            workload={
                "config": _cfg(num_shards=3, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "old0"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-commit-crash",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "new0"},
                            {"action": "put", "key": "k1", "value": "new1"},
                            {"action": "put", "key": "k2", "value": "new2"},
                        ],
                        "crash_point": "after_decision_before_apply",
                    },
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1", "k2"]},
                    {"op": "inspect_replica", "shard": 1, "replica": 2},
                ],
            },
        ),
        CaseSpec(
            case_id="core_2pc_crash_mid_apply_idempotent",
            group="core",
            feature_area="crash_recovery",
            title="Mid-apply crash finishes remaining shards without bumping applied versions",
            workload={
                "config": _cfg(num_shards=3, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "v1"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-mid-apply",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "v2"},
                            {"action": "put", "key": "k1", "value": "b1"},
                            {"action": "put", "key": "k2", "value": "c1"},
                        ],
                        "crash_point": "mid_apply",
                    },
                    {"op": "inspect_replica", "shard": 0, "replica": 0},
                    {"op": "inspect_replica", "shard": 2, "replica": 0},
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1", "k2"]},
                ],
            },
        ),
        CaseSpec(
            case_id="core_2pc_participant_crash_after_prepare",
            group="core",
            feature_area="crash_recovery",
            title="Participant crashing post-prepare commits on quorum and recovers in-doubt WAL",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k1", "value": "before"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-part-crash",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "after0"},
                            {"action": "put", "key": "k1", "value": "after1"},
                        ],
                        "crash_point": "participant_crash_after_prepare",
                        "crash_target": "s1-r2",
                    },
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                    {"op": "recover", "nodes": ["s1-r2"]},
                    {"op": "inspect_replica", "shard": 1, "replica": 2},
                    {"op": "get", "key": "k1"},
                ],
            },
        ),
        CaseSpec(
            case_id="core_recovery_idempotent_double_replay",
            group="core",
            feature_area="crash_recovery",
            title="Repeated recover invocations after crash and torn WAL are strictly idempotent",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {
                        "op": "batch_write",
                        "tx_id": "tx-r1",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "one"},
                            {"action": "put", "key": "k1", "value": "two"},
                        ],
                        "crash_point": "after_decision_before_apply",
                    },
                    {"op": "recover"},
                    {"op": "recover"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-r2",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "bad"},
                            {"action": "put", "key": "k1", "value": "bad"},
                        ],
                        "crash_point": "torn_wal_decision",
                    },
                    {"op": "recover"},
                    {"op": "recover"},
                    {"op": "crash", "nodes": ["coord", "s0-r0", "s1-r1"]},
                    {"op": "recover"},
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                ],
            },
        ),
        CaseSpec(
            case_id="core_wal_bitflip_crc32_rejection",
            group="core",
            feature_area="wal_checksum",
            title="Same-length bit-flipped WAL payload rejected by CRC32 checksum validation",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "good_v1"},
                    {
                        "op": "prepare_tx",
                        "tx_id": "tx-bitflip",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "flipped_v2"},
                            {"action": "put", "key": "k1", "value": "flipped_b1"},
                        ],
                    },
                    {"op": "corrupt_wal", "node": "s0-r1", "mode": "flip_byte", "bytes": 2},
                    {"op": "corrupt_wal", "node": "s1-r0", "mode": "truncate_tail", "bytes": 4},
                    {"op": "crash", "nodes": ["coord", "s0-r1", "s1-r0"]},
                    {"op": "recover"},
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                    {"op": "inspect_replica", "shard": 0, "replica": 1},
                ],
            },
        ),
        CaseSpec(
            case_id="core_quorum_write_and_read_repair",
            group="core",
            feature_area="quorum_read_repair",
            title="Quorum writes tolerate 1 crashed replica and read-repair brings it up to date",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "v1"},
                    {"op": "crash", "nodes": ["s0-r2"]},
                    {"op": "put", "key": "k0", "value": "v2"},
                    {"op": "put", "key": "k0", "value": "v3"},
                    {"op": "recover", "nodes": ["s0-r2"]},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "get", "key": "k0"},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "get", "key": "k0"},
                ],
            },
        ),
        CaseSpec(
            case_id="core_tombstone_anti_resurrection_read_repair",
            group="core",
            feature_area="quorum_read_repair",
            title="Versioned tombstones prevent stale lagging replicas from resurrecting deleted keys",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "alive_v1"},
                    {"op": "crash", "nodes": ["s0-r2"]},
                    {"op": "delete", "key": "k0"},
                    {"op": "recover", "nodes": ["s0-r2"]},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "get", "key": "k0"},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "crash", "nodes": ["s0-r0"]},
                    {"op": "get", "key": "k0"},
                ],
            },
        ),
        CaseSpec(
            case_id="core_partition_minority_write_rejected",
            group="core",
            feature_area="epoch_fencing",
            title="Minority partition leader rejects writes and elections while majority progresses",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "v1"},
                    {"op": "partition", "isolated": ["s0-r0"]},
                    {"op": "elect_leader", "shard": 0, "replica": 0},
                    {"op": "put", "key": "k0", "value": "split_put", "via_replica": 0},
                    {"op": "delete", "key": "k0", "via_replica": 0},
                    {"op": "elect_leader", "shard": 0, "replica": 1},
                    {"op": "put", "key": "k0", "value": "majority_v2"},
                    {"op": "get", "key": "k0"},
                ],
            },
        ),
        CaseSpec(
            case_id="core_epoch_fencing_healed_stale_leader",
            group="core",
            feature_area="epoch_fencing",
            title="Healed stale epoch-1 leader is fenced with STALE_EPOCH and synced via read-repair",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "v1"},
                    {"op": "partition", "isolated": ["s0-r0"]},
                    {"op": "elect_leader", "shard": 0, "replica": 1},
                    {"op": "put", "key": "k0", "value": "v2_ep2"},
                    {"op": "heal"},
                    {"op": "put", "key": "k0", "value": "stale_via_r0", "via_replica": 0},
                    {"op": "inspect_replica", "shard": 0, "replica": 0},
                    {"op": "put", "key": "k0", "value": "stale_explicit", "epoch": 1},
                    {"op": "get", "key": "k0"},
                    {"op": "inspect_replica", "shard": 0, "replica": 0},
                ],
            },
        ),
        CaseSpec(
            case_id="core_lock_conflict_no_dirty_read_no_leak",
            group="core",
            feature_area="snapshot_locks",
            title="Concurrent overlapping tx aborts with TX_CONFLICT without dirty reads or leaked locks",
            workload={
                "config": _cfg(num_shards=3, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "base0"},
                    {"op": "put", "key": "k1", "value": "base1"},
                    {
                        "op": "prepare_tx",
                        "tx_id": "tx-holder",
                        "writes": [
                            {"action": "put", "key": "k1", "value": "pending1"},
                            {"action": "put", "key": "k2", "value": "pending2"},
                        ],
                    },
                    {"op": "batch_get", "keys": ["k0", "k1", "k2"]},
                    {"op": "put", "key": "k1", "value": "conflict_put"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-conflicter",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "should_rollback"},
                            {"action": "put", "key": "k1", "value": "conflict_batch"},
                        ],
                    },
                    # Verify k0 lock from tx-conflicter was cleanly rolled back
                    {"op": "put", "key": "k0", "value": "free_k0"},
                    {"op": "commit_tx", "tx_id": "tx-holder"},
                    {"op": "batch_get", "keys": ["k0", "k1", "k2"]},
                ],
            },
        ),
        CaseSpec(
            case_id="core_cross_shard_snapshot_isolation",
            group="core",
            feature_area="snapshot_locks",
            title="Cross-shard snapshot_seq reads see atomic before/after batch state even across crashes",
            workload={
                "config": _cfg(num_shards=3, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": 500},
                    {"op": "put", "key": "k1", "value": 500},
                    {"op": "crash", "nodes": ["s0-r2", "s1-r2"]},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-xfer",
                        "writes": [
                            {"action": "put", "key": "k0", "value": 350},
                            {"action": "put", "key": "k1", "value": 650},
                        ],
                    },
                    {"op": "put", "key": "k0", "value": 300},
                    {"op": "delete", "key": "k1"},
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1"], "snapshot_seq": 2},
                    {"op": "batch_get", "keys": ["k0", "k1"], "snapshot_seq": 3},
                    {"op": "batch_get", "keys": ["k0", "k1"], "snapshot_seq": 4},
                    {"op": "batch_get", "keys": ["k0", "k1"], "snapshot_seq": 5},
                ],
            },
        ),

        # ===================================================================
        # EDGE CASES (20 x 0.70 = 14.0 pts)
        # ===================================================================
        CaseSpec(
            case_id="edge_batch_write_duplicate_key_last_write_wins",
            group="edge",
            feature_area="2pc_atomic",
            title="Duplicate keys in single batch_write collapse via last-write-wins with single version bump",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "init"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-dup",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "first"},
                            {"action": "put", "key": "k0", "value": "second"},
                            {"action": "put", "key": "k1", "value": "temp"},
                            {"action": "delete", "key": "k1"},
                        ],
                    },
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                    {"op": "inspect_replica", "shard": 1, "replica": 0},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_batch_write_single_shard_mid_prepare_and_mid_apply",
            group="edge",
            feature_area="crash_recovery",
            title="Single-shard batch_write handles partial-replica mid_prepare and mid_apply crashes",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {
                        "op": "batch_write",
                        "tx_id": "tx-1s-midprep",
                        "writes": [{"action": "put", "key": "k0", "value": "abort_me"}],
                        "crash_point": "mid_prepare",
                    },
                    {"op": "recover"},
                    {"op": "get", "key": "k0"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-1s-midapply",
                        "writes": [{"action": "put", "key": "k0", "value": "commit_me"}],
                        "crash_point": "mid_apply",
                    },
                    {"op": "inspect_replica", "shard": 0, "replica": 0},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "recover"},
                    {"op": "get", "key": "k0"},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_batch_write_partial_shard_stale_epoch_rollback",
            group="edge",
            feature_area="epoch_fencing",
            title="Batch write preparing shard 0 then hitting STALE_EPOCH on shard 1 aborts shard 0 cleanly",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "elect_leader", "shard": 1, "replica": 1},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-stale-s1",
                        "epochs": {"0": 1, "1": 1},
                        "writes": [
                            {"action": "put", "key": "k0", "value": "x"},
                            {"action": "put", "key": "k1", "value": "y"},
                        ],
                    },
                    {"op": "inspect_replica", "shard": 0, "replica": 0},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                    {"op": "put", "key": "k0", "value": "ok0"},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_batch_write_partial_shard_quorum_loss_rollback",
            group="edge",
            feature_area="quorum_read_repair",
            title="Batch write preparing shard 0 then failing quorum on shard 1 releases shard 0 locks",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "crash", "nodes": ["s1-r1", "s1-r2"]},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-qfail",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "rolled_back"},
                            {"action": "put", "key": "k1", "value": "unreachable"},
                        ],
                    },
                    {"op": "inspect_replica", "shard": 0, "replica": 0},
                    {"op": "put", "key": "k0", "value": "succeeds"},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_prepare_tx_participant_crash_keeps_active_lock",
            group="edge",
            feature_area="crash_recovery",
            title="Participant crash and recovery while coordinator is alive preserves active prepare_tx",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {
                        "op": "prepare_tx",
                        "tx_id": "tx-live",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "val0"},
                            {"action": "put", "key": "k1", "value": "val1"},
                        ],
                    },
                    {"op": "crash", "nodes": ["s0-r2"]},
                    {"op": "recover", "nodes": ["s0-r2"]},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "put", "key": "k0", "value": "blocked"},
                    {"op": "commit_tx", "tx_id": "tx-live"},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_prepare_tx_coord_crash_presumed_abort",
            group="edge",
            feature_area="crash_recovery",
            title="Explicit prepare_tx followed by coordinator crash triggers Presumed Abort on recover",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {
                        "op": "prepare_tx",
                        "tx_id": "tx-orphan",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "orphan0"},
                            {"action": "put", "key": "k1", "value": "orphan1"},
                        ],
                    },
                    {"op": "crash", "nodes": ["coord"]},
                    {"op": "recover"},
                    {"op": "commit_tx", "tx_id": "tx-orphan"},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                    {"op": "put", "key": "k0", "value": "fresh0"},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_commit_tx_crash_points_and_recovery",
            group="edge",
            feature_area="crash_recovery",
            title="Stepped commit_tx handles torn_wal_decision, after_decision_before_apply, and mid_apply",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {
                        "op": "prepare_tx",
                        "tx_id": "tx-c1",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "aborted"},
                            {"action": "put", "key": "k1", "value": "aborted"},
                        ],
                    },
                    {"op": "commit_tx", "tx_id": "tx-c1", "crash_point": "torn_wal_decision"},
                    {"op": "recover"},
                    {
                        "op": "prepare_tx",
                        "tx_id": "tx-c2",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "ok0"},
                            {"action": "put", "key": "k1", "value": "ok1"},
                        ],
                    },
                    {"op": "commit_tx", "tx_id": "tx-c2", "crash_point": "after_decision_before_apply"},
                    {"op": "recover"},
                    {
                        "op": "prepare_tx",
                        "tx_id": "tx-c3",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "ok0_v2"},
                            {"action": "put", "key": "k1", "value": "ok1_v2"},
                        ],
                    },
                    {"op": "commit_tx", "tx_id": "tx-c3", "crash_point": "mid_apply"},
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_abort_tx_partitioned_replica_delayed_unlock",
            group="edge",
            feature_area="snapshot_locks",
            title="Partitioned replica clears stale prepare lock once healed and recovered after abort_tx",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {
                        "op": "prepare_tx",
                        "tx_id": "tx-part-ab",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "x"},
                            {"action": "put", "key": "k1", "value": "y"},
                        ],
                    },
                    {"op": "partition", "isolated": ["s0-r2"]},
                    {"op": "abort_tx", "tx_id": "tx-part-ab"},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "heal"},
                    {"op": "recover"},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "put", "key": "k0", "value": "unlocked"},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_delayed_rollforward_across_partition_and_crash",
            group="edge",
            feature_area="crash_recovery",
            title="Delayed roll-forward completes second shard after partition heals and second recover runs",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {
                        "op": "batch_write",
                        "tx_id": "tx-delay-rf",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "d0"},
                            {"action": "put", "key": "k1", "value": "d1"},
                        ],
                        "crash_point": "after_decision_before_apply",
                    },
                    {"op": "partition", "isolated": ["s1-r0", "s1-r1"]},
                    {"op": "recover"},
                    {"op": "get", "key": "k0"},
                    {"op": "get", "key": "k1"},
                    {"op": "heal"},
                    {"op": "recover"},
                    {"op": "recover"},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_quorum_loss_2_of_3_blocks_all_ops",
            group="edge",
            feature_area="quorum_read_repair",
            title="Losing 2 of 3 replicas blocks put, delete, get, batch_get, and election until recovery",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "init"},
                    {"op": "put", "key": "k1", "value": "ok1"},
                    {"op": "crash", "nodes": ["s0-r1", "s0-r2"]},
                    {"op": "put", "key": "k0", "value": "fail"},
                    {"op": "delete", "key": "k0"},
                    {"op": "get", "key": "k0"},
                    {"op": "batch_get", "keys": ["k1", "k0"]},
                    {"op": "elect_leader", "shard": 0, "replica": 0},
                    {"op": "recover", "nodes": ["s0-r1"]},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_rf5_quorum_of_3_survives_2_failures",
            group="edge",
            feature_area="quorum_read_repair",
            title="RF=5 shard survives 2 crashed replicas, read-repairs both on return, fails with 3 down",
            workload={
                "config": _cfg(num_shards=2, rf=5),
                "operations": [
                    {"op": "put", "key": "k0", "value": "v1"},
                    {"op": "crash", "nodes": ["s0-r3", "s0-r4"]},
                    {"op": "put", "key": "k0", "value": "v2"},
                    {"op": "crash", "nodes": ["s0-r2"]},
                    {"op": "put", "key": "k0", "value": "v3_fail"},
                    {"op": "recover", "nodes": ["s0-r2", "s0-r3", "s0-r4"]},
                    {"op": "get", "key": "k0"},
                    {"op": "get", "key": "k0"},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_read_repair_disabled_flag",
            group="edge",
            feature_area="quorum_read_repair",
            title="get with read_repair=False returns latest value without mutating lagging replica",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "v1"},
                    {"op": "crash", "nodes": ["s0-r2"]},
                    {"op": "put", "key": "k0", "value": "v2"},
                    {"op": "recover", "nodes": ["s0-r2"]},
                    {"op": "get", "key": "k0", "read_repair": False},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                    {"op": "get", "key": "k0", "read_repair": True},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_tombstone_delete_then_reinsert_then_delete_repair",
            group="edge",
            feature_area="quorum_read_repair",
            title="Multi-generation put->delete->put->delete with intermittent crashes and snapshots",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "g1"},
                    {"op": "crash", "nodes": ["s0-r2"]},
                    {"op": "delete", "key": "k0"},
                    {"op": "put", "key": "k0", "value": "g3"},
                    {"op": "delete", "key": "k0"},
                    {"op": "recover", "nodes": ["s0-r2"]},
                    {"op": "get", "key": "k0"},
                    {"op": "get", "key": "k0", "snapshot_seq": 1},
                    {"op": "get", "key": "k0", "snapshot_seq": 2},
                    {"op": "get", "key": "k0", "snapshot_seq": 3},
                    {"op": "get", "key": "k0", "snapshot_seq": 4},
                    {"op": "inspect_replica", "shard": 0, "replica": 2},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_multi_epoch_failover_chain_and_invalid_epoch",
            group="edge",
            feature_area="epoch_fencing",
            title="Chained failovers across epochs 1->2->3->5 reject STALE_EPOCH and INVALID_EPOCH",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "elect_leader", "shard": 0, "replica": 1},
                    {"op": "elect_leader", "shard": 0, "replica": 2, "epoch": 2},
                    {"op": "elect_leader", "shard": 0, "replica": 2, "epoch": 5},
                    {"op": "put", "key": "k0", "value": "stale", "epoch": 4},
                    {"op": "put", "key": "k0", "value": "future", "epoch": 6},
                    {"op": "put", "key": "k0", "value": "exact", "epoch": 5},
                    {"op": "get", "key": "k0"},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_election_syncs_lagging_quorum_member",
            group="edge",
            feature_area="epoch_fencing",
            title="Electing a lagging replica in a majority quorum syncs missing committed keys",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "crash", "nodes": ["s0-r1"]},
                    {"op": "put", "key": "k0", "value": "committed_on_r0_r2"},
                    {"op": "recover", "nodes": ["s0-r1"]},
                    {"op": "partition", "isolated": ["s0-r0"]},
                    {"op": "elect_leader", "shard": 0, "replica": 1},
                    {"op": "inspect_replica", "shard": 0, "replica": 1},
                    {"op": "put", "key": "k0", "value": "updated_ep2", "via_replica": 1},
                    {"op": "get", "key": "k0"},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_tx_lifecycle_and_duplicate_tx_errors",
            group="edge",
            feature_area="snapshot_locks",
            title="Verifies DUPLICATE_TX, TX_NOT_FOUND, TX_ALREADY_COMMITTED, TX_ALREADY_ABORTED, COORDINATOR_DOWN, NODE_DOWN",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "a", "tx_id": "t-dup"},
                    {"op": "put", "key": "k0", "value": "b", "tx_id": "t-dup"},
                    {"op": "commit_tx", "tx_id": "t-dup"},
                    {"op": "abort_tx", "tx_id": "t-dup"},
                    {"op": "commit_tx", "tx_id": "t-unknown"},
                    {"op": "abort_tx", "tx_id": "t-unknown"},
                    {"op": "prepare_tx", "tx_id": "t-ab", "writes": [{"action": "put", "key": "k1", "value": 1}]},
                    {"op": "abort_tx", "tx_id": "t-ab"},
                    {"op": "commit_tx", "tx_id": "t-ab"},
                    {"op": "crash", "nodes": ["s0-r2"]},
                    {"op": "put", "key": "k0", "value": "x", "via_replica": 2},
                    {"op": "get", "key": "k0", "via_replica": 2},
                    {"op": "elect_leader", "shard": 0, "replica": 2},
                    {"op": "crash", "nodes": ["coord"]},
                    {"op": "get", "key": "k0"},
                    {"op": "batch_get", "keys": ["k0"]},
                    {"op": "recover"},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_validation_bool_and_malformed_args",
            group="edge",
            feature_area="validation",
            title="Strict input validation rejects booleans for ints, negative snapshot_seq, empty batches, bad partitions",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "x", "epoch": True},
                    {"op": "put", "key": "k0", "value": "x", "via_replica": False},
                    {"op": "get", "key": "k0", "snapshot_seq": -1},
                    {"op": "get", "key": "k0", "snapshot_seq": True},
                    {"op": "get", "key": "k0", "read_repair": "yes"},
                    {"op": "batch_write", "writes": []},
                    {"op": "batch_write", "writes": [{"action": "put", "key": "k0", "value": 1}], "crash_point": "bogus"},
                    {"op": "batch_write", "writes": [{"action": "put", "key": "k0", "value": 1}], "crash_target": "coord"},
                    {"op": "batch_write", "writes": [{"action": "put", "key": "k0", "value": 1}], "crash_target": "s1-r0"},
                    {"op": "batch_get", "keys": []},
                    {"op": "partition", "isolated": ["s0-r0"], "groups": [["s0-r0"]]},
                    {"op": "partition", "groups": [["s0-r0"], ["s0-r0"]]},
                    {"op": "elect_leader", "shard": True, "replica": 0},
                    {"op": "corrupt_wal", "node": "s0-r0", "mode": "bad_mode"},
                    {"op": "crash", "nodes": ["not-a-node"]},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_partition_groups_explicit_multi_way_split",
            group="edge",
            feature_area="epoch_fencing",
            title="Declarative 3-way partition groups isolate replicas across shards independently and heal cleanly",
            workload={
                "config": _cfg(num_shards=2, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "a1"},
                    {"op": "put", "key": "k1", "value": "b1"},
                    {
                        "op": "partition",
                        "groups": [
                            ["coord", "s0-r1", "s0-r2", "s1-r0", "s1-r1"],
                            ["s0-r0"],
                            ["s1-r2"],
                        ],
                    },
                    {"op": "put", "key": "k0", "value": "a2"},
                    {"op": "put", "key": "k1", "value": "b2"},
                    {"op": "get", "key": "k0", "via_replica": 0},
                    {"op": "heal"},
                    {"op": "batch_get", "keys": ["k0", "k1"]},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_snapshot_seq_zero_and_future_seq",
            group="edge",
            feature_area="snapshot_locks",
            title="snapshot_seq=0 returns empty view while future snapshot_seq sees latest state",
            workload={
                "config": _cfg(num_shards=4, rf=3),
                "operations": [
                    {"op": "put", "key": "k0", "value": "v1"},
                    {"op": "put", "key": "k1", "value": "w1"},
                    {
                        "op": "batch_write",
                        "tx_id": "tx-all4",
                        "writes": [
                            {"action": "put", "key": "k0", "value": "v2"},
                            {"action": "put", "key": "k1", "value": "w2"},
                            {"action": "put", "key": "k2", "value": "x1"},
                            {"action": "put", "key": "k3", "value": "y1"},
                        ],
                    },
                    {"op": "batch_get", "keys": ["k0", "k1", "k2", "k3"], "snapshot_seq": 0},
                    {"op": "batch_get", "keys": ["k0", "k1", "k2", "k3"], "snapshot_seq": 2},
                    {"op": "batch_get", "keys": ["k0", "k1", "k2", "k3"], "snapshot_seq": 999},
                ],
            },
        ),
        CaseSpec(
            case_id="edge_seeded_stress_transfer_and_crash_storm",
            group="edge",
            feature_area="stress",
            title="Seeded 18-round cross-shard transfer, crash, failover, and tombstone stress storm",
            workload=_build_seeded_stress_workload(),
        ),

        # ===================================================================
        # LEGACY CASES (6 cases: 2x2.0 + 4x1.5 = 10.0 pts)
        # Single-replica RF=1 baseline non-regression suite
        # ===================================================================
        CaseSpec(
            case_id="legacy_single_shard_put_get_overwrite",
            group="legacy",
            feature_area="legacy",
            title="Baseline single-shard put, get, and sequential overwrites",
            workload={
                "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"k": 0}},
                "operations": [
                    {"op": "put", "key": "k", "value": "first"},
                    {"op": "get", "key": "k"},
                    {"op": "put", "key": "k", "value": "second"},
                    {"op": "get", "key": "k"},
                ],
            },
        ),
        CaseSpec(
            case_id="legacy_multi_shard_crc32_routing",
            group="legacy",
            feature_area="legacy",
            title="Baseline deterministic CRC32 routing across 4 shards without key_shards override",
            workload={
                "config": {"num_shards": 4, "replication_factor": 1},
                "operations": [
                    {"op": "put", "key": "alpha", "value": 1},
                    {"op": "put", "key": "beta", "value": 2},
                    {"op": "put", "key": "gamma", "value": 3},
                    {"op": "put", "key": "delta", "value": 4},
                    {"op": "get", "key": "alpha"},
                    {"op": "get", "key": "beta"},
                    {"op": "get", "key": "gamma"},
                    {"op": "get", "key": "delta"},
                ],
            },
        ),
        CaseSpec(
            case_id="legacy_delete_and_reinsert_versions",
            group="legacy",
            feature_area="legacy",
            title="Baseline delete hides key and reinsert continues monotonic version numbering",
            workload={
                "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"item": 1}},
                "operations": [
                    {"op": "put", "key": "item", "value": "v1"},
                    {"op": "delete", "key": "item"},
                    {"op": "get", "key": "item"},
                    {"op": "put", "key": "item", "value": "v2"},
                    {"op": "get", "key": "item"},
                ],
            },
        ),
        CaseSpec(
            case_id="legacy_delete_nonexistent_and_null_values",
            group="legacy",
            feature_area="legacy",
            title="Baseline delete of missing key and storing explicit JSON null value",
            workload={
                "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"n": 0, "m": 1}},
                "operations": [
                    {"op": "delete", "key": "m"},
                    {"op": "get", "key": "m"},
                    {"op": "put", "key": "n", "value": None},
                    {"op": "get", "key": "n"},
                ],
            },
        ),
        CaseSpec(
            case_id="legacy_inspect_replica_and_final_state",
            group="legacy",
            feature_area="legacy",
            title="Baseline inspect_replica on live entries and final_state summary",
            workload={
                "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"x": 0, "y": 1}},
                "operations": [
                    {"op": "put", "key": "x", "value": [1, 2, 3]},
                    {"op": "put", "key": "y", "value": {"ok": True}},
                    {"op": "inspect_replica", "shard": 0, "replica": 0},
                    {"op": "inspect_replica", "shard": 1, "replica": 0},
                ],
            },
        ),
        CaseSpec(
            case_id="legacy_invalid_args_and_unknown_op",
            group="legacy",
            feature_area="legacy",
            title="Baseline invalid argument and unknown operation error codes",
            workload={
                "config": {"num_shards": 2, "replication_factor": 1},
                "operations": [
                    {"op": "put", "key": "", "value": 1},
                    {"op": "put", "key": "a"},
                    {"op": "delete", "key": ""},
                    {"op": "get", "key": ""},
                    {"op": "inspect_replica", "shard": 9, "replica": 0},
                    {"op": "does_not_exist"},
                ],
            },
        ),
    ]
    return cases
