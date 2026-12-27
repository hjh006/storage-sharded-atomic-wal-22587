from __future__ import annotations

"""Comprehensive regression test suite for Sharded Replicated KV Storage Engine.

Covers all 5 core distributed storage feature groups and high-signal edge cases:
1. Atomic Cross-Shard Batch Writes (2PC over Durable CRC32 WAL)
2. Crash-Point Injection, Torn WAL Checksum/Truncation Recovery & Idempotent Replay
3. Replica Quorum Writes/Reads, Versioned Tombstones & Read-Repair
4. Network Partitions & Monotonic Epoch Fencing (Split-Brain Prevention)
5. Cross-Shard Snapshot Isolation, Linearizable Reads & Lock Conflict Handling
"""

import copy
import random
import unittest

import engine


def _base_cfg(num_shards: int = 3, rf: int = 3) -> dict:
    return {
        "num_shards": num_shards,
        "replication_factor": rf,
        "key_shards": {
            "a": 0,
            "a2": 0,
            "b": 1,
            "b2": 1,
            "c": 2 % num_shards,
        },
    }


class TestShardedAtomicWAL(unittest.TestCase):
    def test_01_cross_shard_batch_write_atomic_commit(self) -> None:
        wl = {
            "config": _base_cfg(),
            "operations": [
                {
                    "op": "batch_write",
                    "tx_id": "tx-init",
                    "writes": [
                        {"action": "put", "key": "a", "value": 100},
                        {"action": "put", "key": "b", "value": 200},
                        {"action": "put", "key": "c", "value": 300},
                    ],
                },
                {"op": "batch_get", "keys": ["a", "b", "c"]},
            ],
        }
        out = engine.run(wl)
        bw, bg = out["results"]
        self.assertTrue(bw["ok"])
        self.assertEqual(bw["commit_seq"], 1)
        self.assertEqual(bw["shards"], [0, 1, 2])
        self.assertTrue(bg["ok"])
        self.assertEqual([it["value"] for it in bg["items"]], [100, 200, 300])
        self.assertEqual(bg["repaired_replicas"], [])

    def test_02_crash_mid_prepare_aborts_atomically_and_releases_locks(self) -> None:
        wl = {
            "config": _base_cfg(),
            "operations": [
                {"op": "put", "key": "a", "value": "old_a"},
                {"op": "put", "key": "b", "value": "old_b"},
                {
                    "op": "batch_write",
                    "tx_id": "tx-mid-prep",
                    "writes": [
                        {"action": "put", "key": "a", "value": "new_a"},
                        {"action": "put", "key": "b", "value": "new_b"},
                    ],
                    "crash_point": "mid_prepare",
                },
                {"op": "recover"},
                {"op": "batch_get", "keys": ["a", "b"]},
                {"op": "put", "key": "a", "value": "after_unlock"},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][2]["error"], "CRASHED")
        rec = out["results"][3]
        self.assertTrue(rec["ok"])
        self.assertEqual(rec["rolled_back"], ["tx-mid-prep"])
        self.assertEqual(rec["rolled_forward"], [])
        self.assertEqual([it["value"] for it in out["results"][4]["items"]], ["old_a", "old_b"])
        self.assertTrue(out["results"][5]["ok"])
        self.assertEqual(out["final_state"]["shards"]["0"]["active_locks"], [])

    def test_03_crash_after_prepare_before_decision_presumed_abort(self) -> None:
        wl = {
            "config": _base_cfg(),
            "operations": [
                {
                    "op": "batch_write",
                    "tx_id": "tx-no-dec",
                    "writes": [
                        {"action": "put", "key": "a", "value": "x"},
                        {"action": "put", "key": "b", "value": "y"},
                    ],
                    "crash_point": "after_prepare_before_decision",
                },
                {"op": "recover"},
                {"op": "batch_get", "keys": ["a", "b"]},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][0]["error"], "CRASHED")
        self.assertEqual(out["results"][1]["rolled_back"], ["tx-no-dec"])
        self.assertEqual([it["found"] for it in out["results"][2]["items"]], [False, False])
        self.assertEqual(out["final_state"]["commit_seq"], 0)

    def test_04_crash_torn_wal_decision_discards_corrupt_commit_and_aborts(self) -> None:
        wl = {
            "config": _base_cfg(),
            "operations": [
                {"op": "put", "key": "a", "value": "stable"},
                {
                    "op": "batch_write",
                    "tx_id": "tx-torn-dec",
                    "writes": [
                        {"action": "put", "key": "a", "value": "corrupt"},
                        {"action": "put", "key": "b", "value": "corrupt"},
                    ],
                    "crash_point": "torn_wal_decision",
                },
                {"op": "recover"},
                {"op": "recover"},
                {"op": "batch_get", "keys": ["a", "b"]},
            ],
        }
        out = engine.run(wl)
        r1, r2 = out["results"][2], out["results"][3]
        self.assertEqual(r1["torn_records_discarded"], 1)
        self.assertEqual(r1["rolled_back"], ["tx-torn-dec"])
        self.assertEqual(r1["rolled_forward"], [])
        # Second recover is a strict idempotent no-op
        self.assertEqual(r2["torn_records_discarded"], 0)
        self.assertEqual(r2["rolled_back"], [])
        self.assertEqual(r2["rolled_forward"], [])
        self.assertEqual(out["results"][4]["items"][0]["value"], "stable")
        self.assertFalse(out["results"][4]["items"][1]["found"])

    def test_05_crash_after_decision_before_apply_rolls_forward_idempotently(self) -> None:
        wl = {
            "config": _base_cfg(),
            "operations": [
                {
                    "op": "batch_write",
                    "tx_id": "tx-rollfwd",
                    "writes": [
                        {"action": "put", "key": "a", "value": "committed_a"},
                        {"action": "put", "key": "b", "value": "committed_b"},
                        {"action": "put", "key": "c", "value": "committed_c"},
                    ],
                    "crash_point": "after_decision_before_apply",
                },
                {"op": "recover"},
                {"op": "recover"},
                {"op": "batch_get", "keys": ["a", "b", "c"]},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][1]["rolled_forward"], ["tx-rollfwd"])
        self.assertEqual(out["results"][2]["rolled_forward"], [])
        items = out["results"][3]["items"]
        self.assertEqual([it["value"] for it in items], ["committed_a", "committed_b", "committed_c"])
        self.assertEqual([it["version"] for it in items], [1, 1, 1])

    def test_06_crash_mid_apply_does_not_double_increment_versions(self) -> None:
        wl = {
            "config": _base_cfg(),
            "operations": [
                {"op": "put", "key": "a", "value": "v1"},
                {
                    "op": "batch_write",
                    "tx_id": "tx-mid-apply",
                    "writes": [
                        {"action": "put", "key": "a", "value": "v2"},
                        {"action": "put", "key": "b", "value": "b1"},
                    ],
                    "crash_point": "mid_apply",
                },
                {"op": "recover"},
                {"op": "recover"},
                {"op": "batch_get", "keys": ["a", "b"]},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][2]["rolled_forward"], ["tx-mid-apply"])
        self.assertEqual(out["results"][3]["rolled_forward"], [])
        items = out["results"][4]["items"]
        self.assertEqual(items[0]["value"], "v2")
        self.assertEqual(items[0]["version"], 2)
        self.assertEqual(items[1]["value"], "b1")
        self.assertEqual(items[1]["version"], 1)

    def test_07_torn_wal_prepare_and_bitflip_crc32_detection(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {"op": "put", "key": "a", "value": "durable_v1"},
                {"op": "put", "key": "b", "value": "durable_b1"},
                {
                    "op": "batch_write",
                    "tx_id": "tx-torn-prep",
                    "writes": [
                        {"action": "put", "key": "a", "value": "bad_a"},
                        {"action": "put", "key": "b", "value": "bad_b"},
                    ],
                    "crash_point": "torn_wal_prepare",
                    "crash_target": "s1-r2",
                },
                {"op": "recover"},
                # Now flip a byte in s0-r2 WAL after preparing another tx to verify CRC32 check
                {
                    "op": "prepare_tx",
                    "tx_id": "tx-flip",
                    "writes": [{"action": "put", "key": "a", "value": "flipped"}],
                },
                {"op": "corrupt_wal", "node": "s0-r2", "mode": "flip_byte", "bytes": 1},
                {"op": "crash", "nodes": ["s0-r2", "coord"]},
                {"op": "recover"},
                {"op": "batch_get", "keys": ["a", "b"]},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][3]["torn_records_discarded"], 1)
        self.assertEqual(out["results"][3]["rolled_back"], ["tx-torn-prep"])
        self.assertEqual(out["results"][7]["torn_records_discarded"], 1)
        self.assertEqual(out["results"][7]["rolled_back"], ["tx-flip"])
        self.assertEqual([it["value"] for it in out["results"][8]["items"]], ["durable_v1", "durable_b1"])

    def test_08_participant_crash_after_prepare_recovers_committed_state(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {
                    "op": "batch_write",
                    "tx_id": "tx-part-crash",
                    "writes": [
                        {"action": "put", "key": "a", "value": "A"},
                        {"action": "put", "key": "b", "value": "B"},
                    ],
                    "crash_point": "participant_crash_after_prepare",
                    "crash_target": "s1-r2",
                },
                {"op": "inspect_replica", "shard": 1, "replica": 2},
                {"op": "recover", "nodes": ["s1-r2"]},
                {"op": "inspect_replica", "shard": 1, "replica": 2},
            ],
        }
        out = engine.run(wl)
        self.assertTrue(out["results"][0]["ok"])
        self.assertEqual(out["results"][0]["crashed_nodes"], ["s1-r2"])
        self.assertTrue(out["results"][1]["crashed"])
        self.assertEqual(out["results"][2]["rolled_forward"], ["tx-part-crash"])
        insp = out["results"][3]
        self.assertFalse(insp["crashed"])
        self.assertEqual(insp["active_locks"], [])
        self.assertEqual(insp["keys"]["b"]["value"], "B")

    def test_09_quorum_write_and_read_repair_on_lagging_replica(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {"op": "put", "key": "a", "value": "v1"},
                {"op": "crash", "nodes": ["s0-r2"]},
                {"op": "put", "key": "a", "value": "v2"},
                {"op": "recover", "nodes": ["s0-r2"]},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
                {"op": "get", "key": "a"},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
                {"op": "get", "key": "a"},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][2]["written_replicas"], ["s0-r0", "s0-r1"])
        self.assertEqual(out["results"][4]["keys"]["a"]["value"], "v1")
        g1 = out["results"][5]
        self.assertEqual(g1["value"], "v2")
        self.assertEqual(g1["repaired_replicas"], ["s0-r2"])
        self.assertEqual(out["results"][6]["keys"]["a"]["value"], "v2")
        self.assertEqual(out["results"][7]["repaired_replicas"], [])

    def test_10_tombstone_prevents_zombie_resurrection_on_read_repair(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {"op": "put", "key": "a", "value": "alive"},
                {"op": "crash", "nodes": ["s0-r2"]},
                {"op": "delete", "key": "a"},
                {"op": "recover", "nodes": ["s0-r2"]},
                {"op": "get", "key": "a"},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
                {"op": "crash", "nodes": ["s0-r0"]},
                {"op": "get", "key": "a"},
            ],
        }
        out = engine.run(wl)
        g1 = out["results"][4]
        self.assertFalse(g1["found"])
        self.assertIsNone(g1["value"])
        self.assertEqual(g1["repaired_replicas"], ["s0-r2"])
        insp = out["results"][5]
        self.assertTrue(insp["keys"]["a"]["tombstone"])
        self.assertEqual(insp["keys"]["a"]["version"], 2)
        g2 = out["results"][7]
        self.assertFalse(g2["found"])

    def test_11_partition_split_brain_rejected_and_epoch_fenced_after_heal(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {"op": "put", "key": "a", "value": "v1"},
                {"op": "partition", "isolated": ["s0-r0"]},
                {"op": "elect_leader", "shard": 0, "replica": 1},
                # Isolated stale leader cannot form quorum
                {"op": "put", "key": "a", "value": "split", "via_replica": 0},
                # Majority side commits at epoch 2
                {"op": "put", "key": "a", "value": "v2"},
                {"op": "heal"},
                # Healed stale leader still using local epoch 1 is fenced!
                {"op": "put", "key": "a", "value": "zombie_write", "via_replica": 0},
                # Explicit stale epoch token is also fenced
                {"op": "put", "key": "a", "value": "old_token", "epoch": 1},
                {"op": "get", "key": "a"},
            ],
        }
        out = engine.run(wl)
        self.assertTrue(out["results"][2]["ok"])
        self.assertEqual(out["results"][2]["epoch"], 2)
        self.assertEqual(out["results"][3]["error"], "QUORUM_UNAVAILABLE")
        self.assertTrue(out["results"][4]["ok"])
        self.assertEqual(out["results"][4]["epoch"], 2)
        self.assertEqual(out["results"][6]["error"], "STALE_EPOCH")
        self.assertEqual(out["results"][7]["error"], "STALE_EPOCH")
        g = out["results"][8]
        self.assertEqual(g["value"], "v2")
        self.assertEqual(g["epoch"], 2)
        self.assertEqual(g["repaired_replicas"], ["s0-r0"])

    def test_12_concurrent_prepared_tx_lock_conflict_and_no_dirty_reads(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {"op": "put", "key": "a", "value": "base_a"},
                {"op": "put", "key": "b", "value": "base_b"},
                {
                    "op": "prepare_tx",
                    "tx_id": "tx1",
                    "writes": [
                        {"action": "put", "key": "a", "value": "uncommitted_a"},
                        {"action": "put", "key": "b", "value": "uncommitted_b"},
                    ],
                },
                # Dirty read must be prevented
                {"op": "batch_get", "keys": ["a", "b"]},
                # Conflicting batch_write on overlapping key b (plus disjoint a2) must abort cleanly
                {
                    "op": "batch_write",
                    "tx_id": "tx2",
                    "writes": [
                        {"action": "put", "key": "a2", "value": "should_not_leak"},
                        {"action": "put", "key": "b", "value": "conflict_b"},
                    ],
                },
                # Verify a2 lock was released cleanly by tx2's rollback
                {"op": "put", "key": "a2", "value": "ok_a2"},
                {"op": "commit_tx", "tx_id": "tx1"},
                {"op": "batch_get", "keys": ["a", "a2", "b"]},
            ],
        }
        out = engine.run(wl)
        self.assertEqual([it["value"] for it in out["results"][3]["items"]], ["base_a", "base_b"])
        self.assertEqual(out["results"][4]["error"], "TX_CONFLICT")
        self.assertTrue(out["results"][5]["ok"])
        self.assertTrue(out["results"][6]["ok"])
        self.assertEqual(
            [it["value"] for it in out["results"][7]["items"]],
            ["uncommitted_a", "ok_a2", "uncommitted_b"],
        )

    def test_13_cross_shard_snapshot_isolation_across_batch_and_delete(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {"op": "put", "key": "a", "value": 100},
                {"op": "put", "key": "b", "value": 100},
                {
                    "op": "batch_write",
                    "tx_id": "tx-transfer",
                    "writes": [
                        {"action": "put", "key": "a", "value": 70},
                        {"action": "put", "key": "b", "value": 130},
                    ],
                },
                {"op": "delete", "key": "a"},
                {"op": "batch_get", "keys": ["a", "b"], "snapshot_seq": 2},
                {"op": "batch_get", "keys": ["a", "b"], "snapshot_seq": 3},
                {"op": "batch_get", "keys": ["a", "b"], "snapshot_seq": 4},
                {"op": "get", "key": "a", "snapshot_seq": 0},
            ],
        }
        out = engine.run(wl)
        self.assertEqual([it["value"] for it in out["results"][4]["items"]], [100, 100])
        self.assertEqual([it["value"] for it in out["results"][5]["items"]], [70, 130])
        self.assertFalse(out["results"][6]["items"][0]["found"])
        self.assertEqual(out["results"][6]["items"][1]["value"], 130)
        self.assertFalse(out["results"][7]["found"])

    def test_14_abort_tx_and_double_commit_or_abort_errors(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {
                    "op": "prepare_tx",
                    "tx_id": "tx-ab",
                    "writes": [{"action": "put", "key": "a", "value": "tmp"}],
                },
                {"op": "abort_tx", "tx_id": "tx-ab"},
                {"op": "commit_tx", "tx_id": "tx-ab"},
                {"op": "abort_tx", "tx_id": "tx-ab"},
                {"op": "commit_tx", "tx_id": "tx-missing"},
                {"op": "put", "key": "a", "value": "real"},
            ],
        }
        out = engine.run(wl)
        self.assertTrue(out["results"][1]["ok"])
        self.assertEqual(out["results"][2]["error"], "TX_ALREADY_ABORTED")
        self.assertEqual(out["results"][3]["error"], "TX_ALREADY_ABORTED")
        self.assertEqual(out["results"][4]["error"], "TX_NOT_FOUND")
        self.assertTrue(out["results"][5]["ok"])

    def test_15_cross_shard_batch_partial_shard_epoch_stale_aborts_all(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {"op": "elect_leader", "shard": 1, "replica": 1},
                {
                    "op": "batch_write",
                    "tx_id": "tx-stale-s1",
                    "epochs": {"0": 1, "1": 1},
                    "writes": [
                        {"action": "put", "key": "a", "value": "x"},
                        {"action": "put", "key": "b", "value": "y"},
                    ],
                },
                {"op": "batch_get", "keys": ["a", "b"]},
                {"op": "put", "key": "a", "value": "clean"},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][1]["error"], "STALE_EPOCH")
        self.assertEqual([it["found"] for it in out["results"][2]["items"]], [False, False])
        self.assertTrue(out["results"][3]["ok"])
        self.assertEqual(out["final_state"]["shards"]["0"]["active_locks"], [])

    def test_16_quorum_loss_rejects_reads_writes_and_elections(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {"op": "put", "key": "a", "value": "v1"},
                {"op": "crash", "nodes": ["s0-r1", "s0-r2"]},
                {"op": "put", "key": "a", "value": "v2"},
                {"op": "get", "key": "a"},
                {"op": "elect_leader", "shard": 0, "replica": 0},
                {"op": "recover", "nodes": ["s0-r1"]},
                {"op": "get", "key": "a"},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][2]["error"], "QUORUM_UNAVAILABLE")
        self.assertEqual(out["results"][3]["error"], "QUORUM_UNAVAILABLE")
        self.assertEqual(out["results"][4]["error"], "QUORUM_UNAVAILABLE")
        self.assertTrue(out["results"][6]["ok"])
        self.assertEqual(out["results"][6]["value"], "v1")

    def test_17_delayed_recovery_across_partition_and_coord_crash(self) -> None:
        wl = {
            "config": _base_cfg(num_shards=2),
            "operations": [
                {
                    "op": "batch_write",
                    "tx_id": "tx-delay",
                    "writes": [
                        {"action": "put", "key": "a", "value": "da"},
                        {"action": "put", "key": "b", "value": "db"},
                    ],
                    "crash_point": "after_decision_before_apply",
                },
                # Isolate shard 1 quorum before first recover
                {"op": "partition", "isolated": ["s1-r0", "s1-r1"]},
                {"op": "recover"},
                # Shard 0 applied, shard 1 still waiting
                {"op": "get", "key": "a"},
                {"op": "get", "key": "b"},
                {"op": "heal"},
                {"op": "recover"},
                {"op": "batch_get", "keys": ["a", "b"]},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][3]["value"], "da")
        self.assertEqual(out["results"][4]["error"], "QUORUM_UNAVAILABLE")
        self.assertEqual(out["results"][6]["rolled_forward"], ["tx-delay"])
        self.assertEqual([it["value"] for it in out["results"][7]["items"]], ["da", "db"])

    def test_18_seeded_randomized_atomicity_and_conservation_invariant(self) -> None:
        """Seeded stress test verifying sum conservation across random transfers & crashes."""
        rng = random.Random(22587)
        keys = ["k0", "k1", "k2", "k3"]
        cfg = {
            "num_shards": 4,
            "replication_factor": 3,
            "key_shards": {"k0": 0, "k1": 1, "k2": 2, "k3": 3},
        }
        ops = [
            {
                "op": "batch_write",
                "tx_id": "init",
                "writes": [{"action": "put", "key": k, "value": 100} for k in keys],
            }
        ]
        balances = {k: 100 for k in keys}
        crash_modes = [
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
        for step in range(24):
            src, dst = rng.sample(keys, 2)
            amt = rng.randint(1, 15)
            cp = rng.choice(crash_modes)
            tx = {
                "op": "batch_write",
                "tx_id": f"rnd-{step}",
                "writes": [
                    {"action": "put", "key": src, "value": balances[src] - amt},
                    {"action": "put", "key": dst, "value": balances[dst] + amt},
                ],
            }
            if cp is not None:
                tx["crash_point"] = cp
            ops.append(tx)
            if cp is not None:
                ops.append({"op": "recover"})
            # Track expected balances for commits vs aborts
            if cp in (None, "after_decision_before_apply", "mid_apply", "participant_crash_after_prepare"):
                balances[src] -= amt
                balances[dst] += amt

        ops.append({"op": "batch_get", "keys": keys})
        wl = {"config": cfg, "operations": ops}
        snap = copy.deepcopy(wl)
        out1 = engine.run(wl)
        self.assertEqual(wl, snap)
        out2 = engine.run(wl)
        self.assertEqual(out1, out2)

        final_items = out1["results"][-1]["items"]
        observed = {it["key"]: it["value"] for it in final_items}
        self.assertEqual(observed, balances)
        self.assertEqual(sum(observed.values()), 400)
        for sid in ("0", "1", "2", "3"):
            self.assertEqual(out1["final_state"]["shards"][sid]["active_locks"], [])


if __name__ == "__main__":
    unittest.main()
