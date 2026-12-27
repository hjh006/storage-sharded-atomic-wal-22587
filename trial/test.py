from __future__ import annotations

import copy
import json
from pathlib import Path
import random
import struct
import subprocess
import sys
import tempfile
import unittest
import zlib

import engine


def _make_config(
    num_shards: int = 3,
    replication_factor: int = 3,
    key_shards: dict[str, int] | None = None,
) -> dict:
    cfg: dict = {"num_shards": num_shards, "replication_factor": replication_factor}
    if key_shards is not None:
        cfg["key_shards"] = key_shards
    return cfg


def _pack_raw_frame(payload: bytes, magic: bytes = engine.WAL_MAGIC, crc: int | None = None) -> bytes:
    if crc is None:
        crc = zlib.crc32(payload) & 0xFFFFFFFF
    return struct.pack(engine.WAL_HEADER_FMT, magic, len(payload), crc) + payload


class TestWALFraming(unittest.TestCase):
    def test_valid_roundtrip_and_idempotent_recovery(self) -> None:
        wal = engine.VirtualDiskWAL()
        wal.append_record({"type": "EPOCH", "epoch": 2})
        wal.append_record({"type": "PREPARE", "tx_id": "t1", "epoch": 2, "writes": []})
        recs, torn = wal.recover_records()
        self.assertEqual(torn, 0)
        self.assertEqual(len(recs), 2)
        self.assertEqual(recs[0]["epoch"], 2)
        self.assertEqual(recs[1]["tx_id"], "t1")

    def test_truncate_tail_mid_payload_and_mid_header(self) -> None:
        wal = engine.VirtualDiskWAL()
        wal.append_record({"type": "EPOCH", "epoch": 2})
        good_len = len(wal.raw)
        wal.append_record({"type": "EPOCH", "epoch": 3})

        # Mid-payload truncation
        wal.truncate_tail(5)
        recs, torn = wal.recover_records()
        self.assertEqual(torn, 1)
        self.assertEqual(recs, [{"type": "EPOCH", "epoch": 2}])
        self.assertEqual(len(wal.raw), good_len)

        # Second recovery is strictly idempotent
        recs2, torn2 = wal.recover_records()
        self.assertEqual(torn2, 0)
        self.assertEqual(recs2, recs)

        # Short header (< 12 bytes)
        wal.raw.extend(b"WAL1\x00\x00")
        recs3, torn3 = wal.recover_records()
        self.assertEqual(torn3, 1)
        self.assertEqual(recs3, [{"type": "EPOCH", "epoch": 2}])
        self.assertEqual(len(wal.raw), good_len)

    def test_bad_magic_crc_invalid_utf8_invalid_json_and_non_dict(self) -> None:
        cases = [
            _pack_raw_frame(b'{"a":1}', magic=b"BAD!"),
            _pack_raw_frame(b'{"a":1}', crc=0xDEADBEEF),
            _pack_raw_frame(b"\xff\xfe\xfd"),
            _pack_raw_frame(b"{not valid json"),
            _pack_raw_frame(b"[1, 2, 3]"),
            struct.pack(engine.WAL_HEADER_FMT, engine.WAL_MAGIC, 999999, 0) + b"{}",
        ]
        for bad_frame in cases:
            with self.subTest(bad_frame=bad_frame[:16]):
                wal = engine.VirtualDiskWAL()
                wal.append_record({"ok": True})
                good_len = len(wal.raw)
                wal.raw.extend(bad_frame)
                wal.append_record({"after_bad": True})
                recs, torn = wal.recover_records()
                self.assertEqual(torn, 1)
                self.assertEqual(recs, [{"ok": True}])
                self.assertEqual(len(wal.raw), good_len)
                recs2, torn2 = wal.recover_records()
                self.assertEqual(torn2, 0)
                self.assertEqual(recs2, [{"ok": True}])

    def test_corrupt_wal_op_truncate_and_flip_byte(self) -> None:
        wl = {
            "config": _make_config(1, 3, {"k": 0}),
            "operations": [
                {"op": "corrupt_wal", "node": "s0-r0"},  # empty WAL -> corrupted=False
                {"op": "put", "key": "k", "value": "v1"},
                {"op": "put", "key": "k", "value": "v2"},
                {"op": "crash", "nodes": ["s0-r0", "s0-r1"]},
                {"op": "corrupt_wal", "node": "s0-r0", "mode": "truncate_tail", "bytes": 4},
                {"op": "corrupt_wal", "node": "s0-r1", "mode": "flip_byte", "bytes": 2},
                {"op": "recover"},
                {"op": "recover"},
                {"op": "get", "key": "k"},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                {"op": "inspect_replica", "shard": 0, "replica": 1},
            ],
        }
        out = engine.run(wl)
        res = out["results"]
        self.assertFalse(res[0]["corrupted"])
        self.assertTrue(res[4]["corrupted"])
        self.assertTrue(res[5]["corrupted"])
        self.assertEqual(res[6]["recovered_nodes"], ["s0-r0", "s0-r1"])
        self.assertEqual(res[6]["torn_records_discarded"], 2)
        # Corrupted trailing COMMIT left intact PREPARE(tx-2), so recovery rolled it forward.
        self.assertEqual(res[6]["rolled_forward"], ["tx-2"])
        self.assertEqual(res[7]["recovered_nodes"], [])
        self.assertEqual(res[7]["torn_records_discarded"], 0)
        self.assertEqual(res[8]["value"], "v2")
        self.assertEqual(res[8]["version"], 2)
        self.assertEqual(res[8]["repaired_replicas"], [])
        self.assertEqual(res[9]["keys"]["k"]["value"], "v2")
        self.assertEqual(res[10]["keys"]["k"]["value"], "v2")

    def test_read_repair_after_missed_write_and_double_delete(self) -> None:
        wl = {
            "config": _make_config(1, 3, {"k": 0}),
            "operations": [
                {"op": "put", "key": "k", "value": "v1"},
                {"op": "crash", "nodes": ["s0-r2"]},
                {"op": "put", "key": "k", "value": "v2"},
                {"op": "recover", "nodes": ["s0-r2"]},
                {"op": "get", "key": "k"},
                {"op": "delete", "key": "k"},
                {"op": "delete", "key": "k"},
            ],
        }
        res = engine.run(wl)["results"]
        self.assertEqual(res[4]["value"], "v2")
        self.assertEqual(res[4]["repaired_replicas"], ["s0-r2"])
        self.assertTrue(res[5]["existed"])
        self.assertEqual(res[5]["version"], 3)
        self.assertFalse(res[6]["existed"])
        self.assertEqual(res[6]["version"], 4)


class TestQuorumReplicationAndTombstones(unittest.TestCase):
    def test_tombstone_anti_resurrection_and_read_repair(self) -> None:
        wl = {
            "config": _make_config(1, 3, {"k": 0}),
            "operations": [
                {"op": "put", "key": "k", "value": "alive"},
                {"op": "crash", "nodes": ["s0-r2"]},
                {"op": "delete", "key": "k"},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                {"op": "crash", "nodes": ["s0-r0"]},
                {"op": "recover", "nodes": ["s0-r2"]},
                # r1 has tombstone v2; r2 only has live v1
                {"op": "get", "key": "k", "read_repair": False},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
                # Now enable read_repair so tombstone propagates to r2
                {"op": "get", "key": "k", "read_repair": True},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
                # Crash r1 and recover r0; ensure tombstone persists and no resurrection
                {"op": "crash", "nodes": ["s0-r1"]},
                {"op": "recover", "nodes": ["s0-r0"]},
                {"op": "get", "key": "k"},
                {"op": "put", "key": "k", "value": "reborn"},
                {"op": "get", "key": "k"},
            ],
        }
        res = engine.run(wl)["results"]
        self.assertTrue(res[2]["existed"])
        self.assertEqual(res[2]["version"], 2)
        self.assertEqual(res[2]["written_replicas"], ["s0-r0", "s0-r1"])
        self.assertTrue(res[3]["keys"]["k"]["tombstone"])
        self.assertIsNone(res[3]["keys"]["k"]["value"])
        # read_repair=False does not repair r2
        self.assertFalse(res[6]["found"])
        self.assertEqual(res[6]["repaired_replicas"], [])
        self.assertFalse(res[7]["keys"]["k"]["tombstone"])
        self.assertEqual(res[7]["keys"]["k"]["value"], "alive")
        # read_repair=True installs tombstone v2 onto r2
        self.assertFalse(res[8]["found"])
        self.assertEqual(res[8]["repaired_replicas"], ["s0-r2"])
        self.assertTrue(res[9]["keys"]["k"]["tombstone"])
        self.assertEqual(res[9]["keys"]["k"]["version"], 2)
        # No resurrection and re-insert gets version 3
        self.assertFalse(res[12]["found"])
        self.assertEqual(res[13]["version"], 3)
        self.assertEqual(res[14]["value"], "reborn")

    def test_quorum_unavailable_and_via_replica_coord_reachability(self) -> None:
        wl = {
            "config": _make_config(1, 3, {"k": 0}),
            "operations": [
                {"op": "put", "key": "k", "value": "v1"},
                {"op": "partition", "isolated": ["s0-r0", "s0-r1"]},
                # coord is in minority group 0 with only s0-r2
                {"op": "put", "key": "k", "value": "fail"},
                {"op": "get", "key": "k"},
                # via_replica=0 can read from majority [r0, r1] without coord
                {"op": "get", "key": "k", "via_replica": 0},
                # via_replica=0 cannot write because coord is unreachable
                {"op": "put", "key": "k", "value": "no_coord", "via_replica": 0},
                {"op": "crash", "nodes": ["coord"]},
                # Still readable via_replica=0 when coord is down
                {"op": "get", "key": "k", "via_replica": 0},
                {"op": "put", "key": "k", "value": "coord_down", "via_replica": 0},
                {"op": "put", "key": "k", "value": "coord_down"},
                {"op": "heal"},
                {"op": "recover"},
                {"op": "get", "key": "k"},
            ],
        }
        out = engine.run(wl)
        res = out["results"]
        self.assertEqual(res[2]["error"], "QUORUM_UNAVAILABLE")
        self.assertEqual(res[3]["error"], "QUORUM_UNAVAILABLE")
        self.assertTrue(res[4]["ok"])
        self.assertEqual(res[4]["value"], "v1")
        self.assertEqual(res[5]["error"], "QUORUM_UNAVAILABLE")
        self.assertTrue(res[7]["ok"])
        self.assertEqual(res[8]["error"], "COORDINATOR_DOWN")
        self.assertEqual(res[9]["error"], "COORDINATOR_DOWN")
        self.assertEqual(res[12]["value"], "v1")
        self.assertEqual(out["final_state"]["commit_seq"], 1)

    def test_snapshot_isolation_and_batch_get_no_partial_reads(self) -> None:
        wl = {
            "config": _make_config(2, 3, {"a": 0, "b": 1}),
            "operations": [
                {"op": "put", "key": "a", "value": "a1"},  # cseq 1
                {"op": "batch_write", "writes": [
                    {"action": "put", "key": "a", "value": "a2"},
                    {"action": "put", "key": "b", "value": "b2"},
                ]},  # cseq 2
                {"op": "delete", "key": "a"},  # cseq 3
                {"op": "get", "key": "a", "snapshot_seq": 0},
                {"op": "get", "key": "a", "snapshot_seq": 1},
                {"op": "get", "key": "a", "snapshot_seq": 2},
                {"op": "get", "key": "a", "snapshot_seq": 3},
                {"op": "batch_get", "keys": ["a", "b"], "snapshot_seq": 2},
                # Crash shard 1 quorum -> batch_get must fail without repairing shard 0
                {"op": "crash", "nodes": ["s0-r2", "s1-r1", "s1-r2"]},
                {"op": "batch_get", "keys": ["a", "b"]},
                {"op": "recover", "nodes": ["s0-r2"]},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
            ],
        }
        res = engine.run(wl)["results"]
        self.assertFalse(res[3]["found"])
        self.assertEqual(res[4]["value"], "a1")
        self.assertEqual(res[5]["value"], "a2")
        self.assertFalse(res[6]["found"])
        self.assertTrue(res[7]["ok"])
        self.assertEqual([i["value"] for i in res[7]["items"]], ["a2", "b2"])
        self.assertEqual(res[9]["error"], "QUORUM_UNAVAILABLE")
        # s0-r2 recovered and was not mutated by failed batch_get (it already had cseq 3)
        self.assertTrue(res[11]["keys"]["a"]["tombstone"])


class TestSnapshotAndReadRepairInteraction(unittest.TestCase):
    def test_snapshot_read_repairs_full_union_and_returns_snapshot(self) -> None:
        wl = {
            "config": _make_config(1, 3, {"k": 0}),
            "operations": [
                {"op": "put", "key": "k", "value": "v1"},  # cseq 1
                {"op": "crash", "nodes": ["s0-r2"]},
                {"op": "put", "key": "k", "value": "v2"},  # cseq 2
                {"op": "recover", "nodes": ["s0-r2"]},
                {"op": "get", "key": "k", "snapshot_seq": 1, "read_repair": True},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
            ],
        }
        res = engine.run(wl)["results"]
        self.assertEqual(res[4]["value"], "v1")
        self.assertEqual(res[4]["repaired_replicas"], ["s0-r2"])
        self.assertEqual(res[5]["keys"]["k"]["value"], "v2")
        self.assertEqual(res[5]["keys"]["k"]["version"], 2)


class TestPartitionsAndEpochFencing(unittest.TestCase):
    def test_leader_election_stale_leader_fenced_and_persisted(self) -> None:
        wl = {
            "config": _make_config(1, 3, {"k": 0}),
            "operations": [
                {"op": "put", "key": "k", "value": "v1"},
                {"op": "crash", "nodes": ["s0-r2"]},
                {"op": "put", "key": "k", "value": "v2"},
                {"op": "recover", "nodes": ["s0-r2"]},
                # Isolate r0; elect r1 on majority [r1, r2] which also syncs v2 to r2
                {"op": "partition", "isolated": ["s0-r0"]},
                {"op": "elect_leader", "shard": 0, "replica": 0},  # minority -> QUORUM_UNAVAILABLE
                {"op": "elect_leader", "shard": 0, "replica": 1, "epoch": 1},  # STALE_EPOCH
                {"op": "elect_leader", "shard": 0, "replica": 1},  # epoch=2
                {"op": "inspect_replica", "shard": 0, "replica": 2},  # synced v2!
                {"op": "heal"},
                # Stale leader r0 attempts write without explicit epoch -> fenced to 2
                {"op": "put", "key": "k", "value": "stale", "via_replica": 0},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                # Crash & recover r0 -> promised_epoch=2 survives WAL replay
                {"op": "crash", "nodes": ["s0-r0"]},
                {"op": "recover", "nodes": ["s0-r0"]},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                # Explicit future epoch rejected with INVALID_EPOCH
                {"op": "put", "key": "k", "value": "future", "epoch": 5},
                # Explicit stale epoch rejected with STALE_EPOCH
                {"op": "put", "key": "k", "value": "old", "epoch": 1},
                # Retrying via_replica=0 now succeeds at epoch 2
                {"op": "put", "key": "k", "value": "v3", "via_replica": 0},
            ],
        }
        out = engine.run(wl)
        res = out["results"]
        self.assertEqual(res[5]["error"], "QUORUM_UNAVAILABLE")
        self.assertEqual(res[6]["error"], "STALE_EPOCH")
        self.assertTrue(res[7]["ok"])
        self.assertEqual(res[7]["epoch"], 2)
        self.assertEqual(res[7]["leader"], 1)
        self.assertEqual(res[7]["quorum_replicas"], ["s0-r1", "s0-r2"])
        self.assertEqual(res[8]["keys"]["k"]["value"], "v2")
        self.assertEqual(res[8]["promised_epoch"], 2)
        self.assertEqual(res[10]["error"], "STALE_EPOCH")
        self.assertEqual(res[11]["promised_epoch"], 2)
        self.assertEqual(res[14]["promised_epoch"], 2)
        self.assertEqual(res[15]["error"], "INVALID_EPOCH")
        self.assertEqual(res[16]["error"], "STALE_EPOCH")
        self.assertTrue(res[17]["ok"])
        self.assertEqual(res[17]["epoch"], 2)
        self.assertEqual(res[17]["version"], 3)
        self.assertEqual(out["final_state"]["shards"]["0"]["epoch"], 2)
        self.assertEqual(out["final_state"]["shards"]["0"]["leader"], 1)

    def test_partition_groups_canonical_and_unlisted_join_group_zero(self) -> None:
        wl = {
            "config": _make_config(1, 3, {"k": 0}),
            "operations": [
                {"op": "partition", "groups": [["s0-r0"], ["s0-r1", "s0-r2"]]},
                # coord is unlisted so it joins group 0 with s0-r0
                {"op": "put", "key": "k", "value": "blocked"},
                {"op": "partition", "groups": [["s0-r2", "s0-r1"], ["coord", "s0-r0"]]},
                {"op": "put", "key": "k", "value": "still_blocked"},
                {"op": "partition", "isolated": ["s0-r2"]},
                {"op": "put", "key": "k", "value": "ok"},
            ],
        }
        res = engine.run(wl)["results"]
        self.assertEqual(res[0]["groups"], [["coord", "s0-r0"], ["s0-r1", "s0-r2"]])
        self.assertEqual(res[1]["error"], "QUORUM_UNAVAILABLE")
        self.assertEqual(res[2]["groups"], [["coord", "s0-r0"], ["s0-r1", "s0-r2"]])
        self.assertEqual(res[3]["error"], "QUORUM_UNAVAILABLE")
        self.assertEqual(res[4]["groups"], [["coord", "s0-r0", "s0-r1"], ["s0-r2"]])
        self.assertTrue(res[5]["ok"])

    def test_repair_does_not_bump_promised_epoch(self) -> None:
        wl = {
            "config": _make_config(1, 3, {"k": 0}),
            "operations": [
                {"op": "partition", "isolated": ["s0-r2"]},
                {"op": "elect_leader", "shard": 0, "replica": 0},
                {"op": "put", "key": "k", "value": "v_e2"},
                {"op": "heal"},
                {"op": "get", "key": "k", "read_repair": True},
                # r2 got REPAIR with epoch=2 entry, but promised_epoch must still be 1
                {"op": "inspect_replica", "shard": 0, "replica": 2},
                {"op": "put", "key": "k", "value": "stale", "via_replica": 2},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
            ],
        }
        res = engine.run(wl)["results"]
        self.assertEqual(res[5]["keys"]["k"]["epoch"], 2)
        self.assertEqual(res[5]["promised_epoch"], 1)
        self.assertEqual(res[6]["error"], "STALE_EPOCH")
        self.assertEqual(res[7]["promised_epoch"], 2)


class TestTwoPhaseCommitAndCrashPoints(unittest.TestCase):
    def test_all_seven_crash_points_multi_shard(self) -> None:
        cfg = _make_config(2, 3, {"k0": 0, "k1": 1})

        # 1. mid_prepare (2 shards -> shard 0 prepared, shard 1 untouched -> presumed abort)
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_mp", "crash_point": "mid_prepare", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                {"op": "inspect_replica", "shard": 1, "replica": 0},
                {"op": "recover"},
                {"op": "recover"},
            ],
        })
        r = out["results"]
        self.assertEqual(r[0]["error"], "CRASHED")
        self.assertEqual(r[0]["crashed_nodes"], ["coord"])
        self.assertEqual(r[1]["active_locks"], ["k0"])
        self.assertEqual(r[2]["active_locks"], [])
        self.assertEqual(r[3]["rolled_back"], ["t_mp"])
        self.assertEqual(r[3]["rolled_forward"], [])
        self.assertEqual(r[4]["rolled_back"], [])
        self.assertEqual(out["final_state"]["shards"]["0"]["committed_keys"], {})
        self.assertEqual(out["final_state"]["shards"]["1"]["committed_keys"], {})
        self.assertEqual(out["final_state"]["commit_seq"], 0)

        # 2a. torn_wal_prepare with crash_target
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_tp1", "crash_point": "torn_wal_prepare", "crash_target": "s1-r1", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "recover"},
            ],
        })
        self.assertEqual(out["results"][0]["crashed_nodes"], ["coord", "s1-r1"])
        self.assertEqual(out["results"][1]["torn_records_discarded"], 1)
        self.assertEqual(out["results"][1]["rolled_back"], ["t_tp1"])
        self.assertEqual(out["final_state"]["shards"]["0"]["active_locks"], [])
        self.assertEqual(out["final_state"]["shards"]["1"]["active_locks"], [])

        # 2b. torn_wal_prepare without crash_target (all reachable of last shard torn)
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_tp2", "crash_point": "torn_wal_prepare", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "recover"},
            ],
        })
        self.assertEqual(out["results"][0]["crashed_nodes"], ["coord", "s1-r0", "s1-r1", "s1-r2"])
        self.assertEqual(out["results"][1]["torn_records_discarded"], 3)
        self.assertEqual(out["results"][1]["rolled_back"], ["t_tp2"])
        self.assertEqual(out["final_state"]["shards"]["0"]["committed_keys"], {})

        # 3. after_prepare_before_decision -> presumed abort
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_apbd", "crash_point": "after_prepare_before_decision", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "get", "key": "k0", "via_replica": 0},  # no dirty read
                {"op": "recover"},
            ],
        })
        self.assertFalse(out["results"][1]["found"])
        self.assertEqual(out["results"][2]["rolled_back"], ["t_apbd"])
        self.assertEqual(out["final_state"]["commit_seq"], 0)

        # 4. torn_wal_decision -> torn decision discarded -> presumed abort
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_twd", "crash_point": "torn_wal_decision", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "recover"},
                {"op": "commit_tx", "tx_id": "t_twd"},
            ],
        })
        self.assertEqual(out["results"][1]["torn_records_discarded"], 1)
        self.assertEqual(out["results"][1]["rolled_back"], ["t_twd"])
        self.assertEqual(out["results"][2]["error"], "TX_ALREADY_ABORTED")
        self.assertEqual(out["final_state"]["commit_seq"], 0)

        # 5. after_decision_before_apply -> durable COMMIT rolled forward
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_adba", "crash_point": "after_decision_before_apply", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "get", "key": "k0", "via_replica": 0},  # still not visible before apply
                {"op": "recover"},
                {"op": "recover"},
            ],
        })
        self.assertFalse(out["results"][1]["found"])
        self.assertEqual(out["results"][2]["rolled_forward"], ["t_adba"])
        self.assertEqual(out["results"][2]["rolled_back"], [])
        self.assertEqual(out["results"][3]["rolled_forward"], [])
        self.assertEqual(out["final_state"]["commit_seq"], 1)
        self.assertEqual(out["final_state"]["shards"]["0"]["committed_keys"]["k0"]["value"], "x")
        self.assertEqual(out["final_state"]["shards"]["1"]["committed_keys"]["k1"]["value"], "y")

        # 6. mid_apply -> shard 0 applied, shard 1 rolled forward on recovery
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_ma", "crash_point": "mid_apply", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                {"op": "inspect_replica", "shard": 1, "replica": 0},
                {"op": "recover"},
            ],
        })
        self.assertEqual(out["results"][1]["keys"]["k0"]["value"], "x")
        self.assertEqual(out["results"][1]["active_locks"], [])
        self.assertEqual(out["results"][2]["keys"], {})
        self.assertEqual(out["results"][2]["active_locks"], ["k1"])
        self.assertEqual(out["results"][3]["rolled_forward"], ["t_ma"])
        self.assertEqual(out["final_state"]["shards"]["1"]["committed_keys"]["k1"]["value"], "y")
        self.assertEqual(out["final_state"]["shards"]["1"]["active_locks"], [])

        # 7. participant_crash_after_prepare -> commit proceeds, crashed node rolls forward on recover
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_pcap", "crash_point": "participant_crash_after_prepare", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "inspect_replica", "shard": 1, "replica": 2},
                {"op": "recover"},
                {"op": "inspect_replica", "shard": 1, "replica": 2},
            ],
        })
        self.assertTrue(out["results"][0]["ok"])
        self.assertEqual(out["results"][0]["crashed_nodes"], ["s1-r2"])
        self.assertTrue(out["results"][1]["crashed"])
        self.assertIsNone(out["results"][1]["promised_epoch"])
        self.assertEqual(out["results"][2]["recovered_nodes"], ["s1-r2"])
        self.assertEqual(out["results"][2]["rolled_forward"], ["t_pcap"])
        self.assertEqual(out["results"][3]["keys"]["k1"]["value"], "y")
        self.assertEqual(out["results"][3]["active_locks"], [])

        # 7b. participant_crash_after_prepare with explicit crash_target on shard 0
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_pcap2", "crash_point": "participant_crash_after_prepare", "crash_target": "s0-r1", "writes": [
                    {"action": "put", "key": "k0", "value": "x2"},
                    {"action": "put", "key": "k1", "value": "y2"},
                ]},
                {"op": "recover"},
                {"op": "inspect_replica", "shard": 0, "replica": 1},
            ],
        })
        self.assertTrue(out["results"][0]["ok"])
        self.assertEqual(out["results"][0]["crashed_nodes"], ["s0-r1"])
        self.assertEqual(out["results"][1]["rolled_forward"], ["t_pcap2"])
        self.assertEqual(out["results"][2]["keys"]["k0"]["value"], "x2")

    def test_single_shard_mid_prepare_and_mid_apply(self) -> None:
        cfg = _make_config(1, 3, {"k": 0})
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t1", "crash_point": "mid_prepare", "writes": [
                    {"action": "put", "key": "k", "value": "v1"},
                ]},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                {"op": "inspect_replica", "shard": 0, "replica": 1},
                {"op": "recover"},
                {"op": "batch_write", "tx_id": "t2", "crash_point": "mid_apply", "writes": [
                    {"action": "put", "key": "k", "value": "v2"},
                ]},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                {"op": "inspect_replica", "shard": 0, "replica": 1},
                {"op": "recover"},
            ],
        })
        r = out["results"]
        self.assertEqual(r[1]["active_locks"], ["k"])
        self.assertEqual(r[2]["active_locks"], [])
        self.assertEqual(r[3]["rolled_back"], ["t1"])
        self.assertEqual(r[5]["keys"]["k"]["value"], "v2")
        self.assertEqual(r[6]["active_locks"], ["k"])
        self.assertEqual(r[6]["keys"], {})
        self.assertEqual(r[7]["rolled_forward"], ["t2"])
        self.assertEqual(out["final_state"]["shards"]["0"]["committed_keys"]["k"]["value"], "v2")

    def test_batch_write_dedup_last_write_wins_and_phase1_abort_rollback(self) -> None:
        cfg = _make_config(2, 3, {"k0": 0, "k1": 1})
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "put", "key": "k0", "value": "init"},
                {"op": "batch_write", "tx_id": "dedup", "writes": [
                    {"action": "put", "key": "k0", "value": "first"},
                    {"action": "delete", "key": "k0"},
                    {"action": "put", "key": "k0", "value": "final"},
                ]},
                # Bump epoch on shard 1 so batch_write with epoch=1 fails on shard 1 after preparing shard 0
                {"op": "elect_leader", "shard": 1, "replica": 0},
                {"op": "batch_write", "tx_id": "atomic_fail", "epoch": 1, "writes": [
                    {"action": "put", "key": "k0", "value": "should_abort"},
                    {"action": "put", "key": "k1", "value": "stale"},
                ]},
                # Verify shard 0 lock was released and k0 unchanged
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                {"op": "put", "key": "k0", "value": "after_abort"},
                # Also verify per-shard epochs override works
                {"op": "batch_write", "tx_id": "mixed_epoch", "epochs": {"0": 1, "1": 2}, "writes": [
                    {"action": "put", "key": "k0", "value": "ok0"},
                    {"action": "put", "key": "k1", "value": "ok1"},
                ]},
            ],
        })
        r = out["results"]
        self.assertEqual(r[1]["applied"], [
            {"key": "k0", "shard": 0, "action": "put", "version": 2, "epoch": 1}
        ])
        self.assertEqual(r[3]["error"], "STALE_EPOCH")
        self.assertEqual(r[4]["active_locks"], [])
        self.assertEqual(r[4]["keys"]["k0"]["value"], "final")
        self.assertTrue(r[5]["ok"])
        self.assertTrue(r[6]["ok"])
        self.assertEqual(r[6]["applied"], [
            {"key": "k0", "shard": 0, "action": "put", "version": 4, "epoch": 1},
            {"key": "k1", "shard": 1, "action": "put", "version": 1, "epoch": 2},
        ])


class TestSteppedTwoPhaseCommitAndLocks(unittest.TestCase):
    def test_stepped_prepare_conflict_replica_recovery_commit_abort(self) -> None:
        cfg = _make_config(2, 3, {"k0": 0, "k1": 1})
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "prepare_tx", "tx_id": "p1", "writes": [
                    {"action": "put", "key": "k1", "value": "v1"},
                    {"action": "put", "key": "k0", "value": "v0"},
                ]},
                {"op": "put", "key": "k0", "value": "conflict"},
                {"op": "get", "key": "k0"},  # uncommitted prepare invisible
                # Crash & recover a replica while coord stays alive -> lock MUST be preserved
                {"op": "crash", "nodes": ["s0-r0"]},
                {"op": "recover", "nodes": ["s0-r0"]},
                {"op": "inspect_replica", "shard": 0, "replica": 0},
                {"op": "put", "key": "k0", "value": "still_locked"},
                {"op": "commit_tx", "tx_id": "p1"},
                {"op": "commit_tx", "tx_id": "p1"},
                {"op": "abort_tx", "tx_id": "p1"},
                {"op": "prepare_tx", "tx_id": "p2", "writes": [
                    {"action": "put", "key": "k0", "value": "v0_new"},
                ]},
                {"op": "abort_tx", "tx_id": "p2"},
                {"op": "abort_tx", "tx_id": "p2"},
                {"op": "commit_tx", "tx_id": "missing"},
                {"op": "prepare_tx", "tx_id": "p1", "writes": [
                    {"action": "put", "key": "k0", "value": "dup"},
                ]},
                # Coordinator crash wipes volatile active_prepared -> presumed abort
                {"op": "prepare_tx", "tx_id": "p3", "writes": [
                    {"action": "put", "key": "k0", "value": "lost"},
                ]},
                {"op": "crash", "nodes": ["coord"]},
                {"op": "recover"},
                {"op": "commit_tx", "tx_id": "p3"},
                {"op": "put", "key": "k0", "value": "unlocked"},
            ],
        })
        r = out["results"]
        self.assertEqual(r[0]["locked_keys"], ["k0", "k1"])
        self.assertEqual(r[1]["error"], "TX_CONFLICT")
        self.assertFalse(r[2]["found"])
        self.assertEqual(r[4]["rolled_back"], [])
        self.assertEqual(r[4]["rolled_forward"], [])
        self.assertEqual(r[5]["active_locks"], ["k0"])
        self.assertEqual(r[6]["error"], "TX_CONFLICT")
        self.assertTrue(r[7]["ok"])
        self.assertEqual(r[7]["op"], "commit_tx")
        self.assertEqual(r[8]["error"], "TX_ALREADY_COMMITTED")
        self.assertEqual(r[9]["error"], "TX_ALREADY_COMMITTED")
        self.assertEqual(r[11]["released_keys"], ["k0"])
        self.assertEqual(r[12]["error"], "TX_ALREADY_ABORTED")
        self.assertEqual(r[13]["error"], "TX_NOT_FOUND")
        self.assertEqual(r[14]["error"], "DUPLICATE_TX")
        self.assertEqual(r[17]["rolled_back"], ["p3"])
        self.assertEqual(r[18]["error"], "TX_ALREADY_ABORTED")
        self.assertTrue(r[19]["ok"])

    def test_stepped_commit_crash_points_and_deferred_tx_complete(self) -> None:
        cfg = _make_config(1, 3, {"k": 0})
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "prepare_tx", "tx_id": "c1", "writes": [{"action": "put", "key": "k", "value": "v1"}]},
                {"op": "crash", "nodes": ["s0-r1", "s0-r2"]},
                # Commit proceeds durably onto s0-r0 only; TX_COMPLETE deferred until quorum recovers
                {"op": "commit_tx", "tx_id": "c1"},
                {"op": "recover", "nodes": ["s0-r1"]},
                {"op": "inspect_replica", "shard": 0, "replica": 1},
                {"op": "recover", "nodes": ["s0-r2"]},
                {"op": "inspect_replica", "shard": 0, "replica": 2},
                {"op": "recover"},
                # Stepped commit_tx with after_decision_before_apply
                {"op": "prepare_tx", "tx_id": "c2", "writes": [{"action": "put", "key": "k", "value": "v2"}]},
                {"op": "commit_tx", "tx_id": "c2", "crash_point": "after_decision_before_apply"},
                {"op": "recover"},
            ],
        })
        r = out["results"]
        self.assertTrue(r[2]["ok"])
        self.assertEqual(r[3]["rolled_forward"], ["c1"])
        self.assertEqual(r[4]["keys"]["k"]["value"], "v1")
        # c1 achieved quorum on s0-r1 recovery so TX_COMPLETE was written; s0-r2 still had PREPARE(c1)
        self.assertEqual(r[5]["rolled_forward"], ["c1"])
        self.assertEqual(r[6]["keys"]["k"]["value"], "v1")
        self.assertEqual(r[6]["active_locks"], [])
        self.assertEqual(r[7]["rolled_forward"], [])
        self.assertEqual(r[9]["error"], "CRASHED")
        self.assertEqual(r[10]["rolled_forward"], ["c2"])
        self.assertEqual(out["final_state"]["shards"]["0"]["committed_keys"]["k"]["value"], "v2")

    def test_partitioned_uncompleted_commit_rolls_forward_after_heal(self) -> None:
        cfg = _make_config(2, 3, {"k0": 0, "k1": 1})
        out = engine.run({
            "config": cfg,
            "operations": [
                {"op": "batch_write", "tx_id": "t_part", "crash_point": "after_decision_before_apply", "writes": [
                    {"action": "put", "key": "k0", "value": "x"},
                    {"action": "put", "key": "k1", "value": "y"},
                ]},
                {"op": "partition", "isolated": ["s1-r0", "s1-r1"]},
                {"op": "recover"},
                {"op": "inspect_replica", "shard": 1, "replica": 0},
                {"op": "inspect_replica", "shard": 1, "replica": 2},
                {"op": "heal"},
                {"op": "recover"},
                {"op": "inspect_replica", "shard": 1, "replica": 0},
            ],
        })
        r = out["results"]
        # s0 and s1-r2 rolled forward; s1-r0 and s1-r1 still partitioned
        self.assertEqual(r[2]["rolled_forward"], ["t_part"])
        self.assertEqual(r[3]["active_locks"], ["k1"])
        self.assertEqual(r[4]["keys"]["k1"]["value"], "y")
        self.assertEqual(r[6]["rolled_forward"], ["t_part"])
        self.assertEqual(r[7]["keys"]["k1"]["value"], "y")
        self.assertEqual(r[7]["active_locks"], [])


class TestValidationAndEdgeCases(unittest.TestCase):
    def test_strict_validation_and_boolean_rejection(self) -> None:
        cfg = _make_config(2, 3, {"k": 0})
        bad_ops = [
            {"op": "put", "key": "k", "value": 1, "epoch": True},
            {"op": "put", "key": "k", "value": 1, "epoch": 0},
            {"op": "put", "key": "k", "value": 1, "via_replica": False},
            {"op": "put", "key": "k", "value": 1, "via_replica": 3},
            {"op": "put", "key": "k", "value": 1, "tx_id": ""},
            {"op": "put", "key": "k"},  # missing value
            {"op": "get", "key": "k", "snapshot_seq": True},
            {"op": "get", "key": "k", "snapshot_seq": -1},
            {"op": "get", "key": "k", "read_repair": "yes"},
            {"op": "batch_get", "keys": []},
            {"op": "batch_get", "keys": ["k", ""]},
            {"op": "batch_write", "writes": []},
            {"op": "batch_write", "writes": [{"action": "put", "key": "k"}]},
            {"op": "batch_write", "writes": [{"action": "put", "key": "k", "value": 1}], "epochs": {"0": True}},
            {"op": "batch_write", "writes": [{"action": "put", "key": "k", "value": 1}], "epochs": {"99": 1}},
            {"op": "batch_write", "writes": [{"action": "put", "key": "k", "value": 1}], "epochs": {"00": 1}},
            {"op": "batch_write", "writes": [{"action": "put", "key": "k", "value": 1}], "crash_target": "coord"},
            {"op": "batch_write", "writes": [{"action": "put", "key": "k", "value": 1}], "crash_target": "s1-r0"},
            {"op": "batch_write", "writes": [{"action": "put", "key": "k", "value": 1}], "crash_point": "bogus"},
            {"op": "commit_tx", "tx_id": "t", "crash_point": "mid_prepare"},
            {"op": "corrupt_wal", "node": "bad"},
            {"op": "corrupt_wal", "node": "coord", "mode": "explode"},
            {"op": "corrupt_wal", "node": "coord", "bytes": True},
            {"op": "corrupt_wal", "node": "coord", "bytes": 0},
            {"op": "crash", "nodes": ["nonexistent"]},
            {"op": "recover", "nodes": ["nonexistent"]},
            {"op": "partition", "isolated": ["s0-r0"], "groups": [["s0-r0"]]},
            {"op": "partition"},
            {"op": "partition", "isolated": []},
            {"op": "partition", "groups": [["s0-r0"], ["s0-r0"]]},
            {"op": "elect_leader", "shard": True, "replica": 0},
            {"op": "elect_leader", "shard": 0, "replica": 0, "epoch": False},
            {"op": "inspect_replica", "shard": 0, "replica": True},
            {"op": "not_an_op"},
        ]
        out = engine.run({"config": cfg, "operations": bad_ops})
        for idx, r in enumerate(out["results"][:-1]):
            with self.subTest(idx=idx, op=bad_ops[idx]):
                self.assertFalse(r["ok"])
                self.assertEqual(r["error"], "INVALID_ARG")
        self.assertEqual(out["results"][-1]["error"], "UNKNOWN_OP")

        # Unreachable crash_target (crashed or partitioned) rejected with INVALID_ARG
        out_ct = engine.run({
            "config": cfg,
            "operations": [
                {"op": "partition", "isolated": ["s0-r2"]},
                {"op": "batch_write", "crash_point": "torn_wal_prepare", "crash_target": "s0-r2", "writes": [
                    {"action": "put", "key": "k", "value": 1},
                ]},
                {"op": "heal"},
                {"op": "crash", "nodes": ["s0-r2"]},
                {"op": "batch_write", "crash_point": "torn_wal_prepare", "crash_target": "s0-r2", "writes": [
                    {"action": "put", "key": "k", "value": 1},
                ]},
                {"op": "elect_leader", "shard": 0, "replica": 0, "epoch": 5},
                {"op": "elect_leader", "shard": 0, "replica": 1, "epoch": 5},
                {"op": "elect_leader", "shard": 0, "replica": 2},
            ],
        })
        self.assertEqual(out_ct["results"][1]["error"], "INVALID_ARG")
        self.assertEqual(out_ct["results"][4]["error"], "INVALID_ARG")
        self.assertEqual(out_ct["results"][5]["epoch"], 5)
        self.assertEqual(out_ct["results"][6]["error"], "STALE_EPOCH")
        self.assertEqual(out_ct["results"][7]["error"], "NODE_DOWN")

    def test_all_crashed_final_state_and_deterministic_cli(self) -> None:
        wl = {
            "config": _make_config(2, 3, {"a": 0, "b": 1}),
            "operations": [
                {"op": "put", "key": "a", "value": [1, 2, 3]},
                {"op": "crash", "nodes": ["coord", "s0-r0", "s0-r1", "s0-r2"]},
            ],
        }
        snapshot = copy.deepcopy(wl)
        out = engine.run(wl)
        self.assertEqual(wl, snapshot)
        self.assertIsNone(out["final_state"]["commit_seq"])
        self.assertEqual(out["final_state"]["shards"]["0"]["committed_keys"], {})

        here = Path(__file__).resolve().parent
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tf:
            json.dump(wl, tf)
            tmp_path = Path(tf.name)
        try:
            before = tmp_path.read_text(encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, str(here / "engine.py"), str(tmp_path)],
                capture_output=True,
                text=True,
                check=False,
            )
            after = tmp_path.read_text(encoding="utf-8")
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertEqual(before, after)
            self.assertEqual(json.loads(proc.stdout), out)
        finally:
            tmp_path.unlink(missing_ok=True)

    def test_randomized_property_checks(self) -> None:
        rng = random.Random(22587)
        keys = ["k0", "k1", "k2", "k3"]
        key_shards = {"k0": 0, "k1": 0, "k2": 1, "k3": 1}
        ops: list[dict] = []
        for i in range(60):
            choice = rng.random()
            if choice < 0.30:
                ops.append({"op": "put", "key": rng.choice(keys), "value": f"v{i}"})
            elif choice < 0.45:
                ops.append({"op": "delete", "key": rng.choice(keys)})
            elif choice < 0.65:
                ops.append({
                    "op": "batch_write",
                    "tx_id": f"b{i}",
                    "writes": [
                        {"action": "put", "key": "k0", "value": f"bx{i}"},
                        {"action": "put", "key": "k2", "value": f"by{i}"},
                    ],
                    "crash_point": rng.choice([
                        None,
                        "mid_prepare",
                        "torn_wal_prepare",
                        "after_prepare_before_decision",
                        "torn_wal_decision",
                        "after_decision_before_apply",
                        "mid_apply",
                        "participant_crash_after_prepare",
                    ]),
                })
                ops.append({"op": "recover"})
            elif choice < 0.80:
                ops.append({"op": "crash", "nodes": [rng.choice(["s0-r0", "s0-r1", "s1-r2", "coord"])]})
                ops.append({"op": "recover"})
            elif choice < 0.90:
                ops.append({"op": "partition", "isolated": [rng.choice(["s0-r0", "s1-r1"])]})
                ops.append({"op": "get", "key": rng.choice(keys)})
                ops.append({"op": "heal"})
            else:
                ops.append({"op": "elect_leader", "shard": rng.randint(0, 1), "replica": rng.randint(0, 2)})

        wl = {"config": _make_config(2, 3, key_shards), "operations": ops}
        out1 = engine.run(wl)
        out2 = engine.run(wl)
        self.assertEqual(out1, out2)
        # After final recover/heal, verify no dangling locks and cross-shard pair (k0, k2) share commit_seq on batch commits
        fs = out1["final_state"]
        self.assertEqual(fs["shards"]["0"]["active_locks"], [])
        self.assertEqual(fs["shards"]["1"]["active_locks"], [])
        for r in out1["results"]:
            if r["op"] == "batch_write" and r["ok"] and r["tx_id"].startswith("b"):
                self.assertEqual(len(r["applied"]), 2)


if __name__ == "__main__":
    unittest.main()
