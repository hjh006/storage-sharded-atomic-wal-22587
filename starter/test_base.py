from __future__ import annotations

import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest

import engine


class TestStorageBase(unittest.TestCase):
    def test_single_shard_put_and_get(self) -> None:
        wl = {
            "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"k1": 0}},
            "operations": [
                {"op": "put", "key": "k1", "value": "hello"},
                {"op": "get", "key": "k1"},
            ],
        }
        out = engine.run(wl)
        r0, r1 = out["results"]
        self.assertTrue(r0["ok"])
        self.assertEqual(r0["version"], 1)
        self.assertEqual(r0["epoch"], 1)
        self.assertEqual(r0["commit_seq"], 1)
        self.assertTrue(r1["ok"])
        self.assertTrue(r1["found"])
        self.assertEqual(r1["value"], "hello")
        self.assertEqual(r1["version"], 1)

    def test_overwrite_increments_version_and_commit_seq(self) -> None:
        wl = {
            "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"k1": 0}},
            "operations": [
                {"op": "put", "key": "k1", "value": 10},
                {"op": "put", "key": "k1", "value": 20},
                {"op": "put", "key": "k1", "value": None},
                {"op": "get", "key": "k1"},
            ],
        }
        out = engine.run(wl)
        self.assertEqual([r["version"] for r in out["results"][:3]], [1, 2, 3])
        self.assertEqual([r["commit_seq"] for r in out["results"][:3]], [1, 2, 3])
        g = out["results"][3]
        self.assertTrue(g["found"])
        self.assertIsNone(g["value"])
        self.assertEqual(g["version"], 3)

    def test_delete_removes_live_visibility_and_reinsert_continues_version(self) -> None:
        wl = {
            "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"k1": 0}},
            "operations": [
                {"op": "put", "key": "k1", "value": "a"},
                {"op": "delete", "key": "k1"},
                {"op": "get", "key": "k1"},
                {"op": "put", "key": "k1", "value": "b"},
                {"op": "get", "key": "k1"},
            ],
        }
        out = engine.run(wl)
        d = out["results"][1]
        self.assertTrue(d["ok"])
        self.assertTrue(d["existed"])
        self.assertEqual(d["version"], 2)
        g_deleted = out["results"][2]
        self.assertFalse(g_deleted["found"])
        self.assertIsNone(g_deleted["value"])
        g_reinserted = out["results"][4]
        self.assertTrue(g_reinserted["found"])
        self.assertEqual(g_reinserted["value"], "b")
        self.assertEqual(g_reinserted["version"], 3)

    def test_delete_missing_key(self) -> None:
        wl = {
            "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"ghost": 1}},
            "operations": [
                {"op": "delete", "key": "ghost"},
                {"op": "get", "key": "ghost"},
            ],
        }
        out = engine.run(wl)
        self.assertTrue(out["results"][0]["ok"])
        self.assertFalse(out["results"][0]["existed"])
        self.assertFalse(out["results"][1]["found"])

    def test_deterministic_shard_routing(self) -> None:
        wl = {
            "config": {"num_shards": 4, "replication_factor": 1},
            "operations": [
                {"op": "put", "key": "user:100", "value": "alice"},
                {"op": "put", "key": "user:200", "value": "bob"},
                {"op": "get", "key": "user:100"},
                {"op": "get", "key": "user:200"},
            ],
        }
        out = engine.run(wl)
        s1 = engine.route_key("user:100", 4)
        s2 = engine.route_key("user:200", 4)
        self.assertEqual(out["results"][0]["shard"], s1)
        self.assertEqual(out["results"][2]["shard"], s1)
        self.assertEqual(out["results"][1]["shard"], s2)
        self.assertEqual(out["results"][3]["shard"], s2)
        self.assertEqual(out["final_state"]["shards"][str(s1)]["committed_keys"]["user:100"]["value"], "alice")

    def test_invalid_arguments_rejected(self) -> None:
        wl = {
            "config": {"num_shards": 2, "replication_factor": 1},
            "operations": [
                {"op": "put", "key": "", "value": "bad"},
                {"op": "get", "key": ""},
                {"op": "delete", "key": ""},
                {"op": "unknown_xyz"},
            ],
        }
        out = engine.run(wl)
        self.assertEqual(out["results"][0]["error"], "INVALID_ARG")
        self.assertEqual(out["results"][1]["error"], "INVALID_ARG")
        self.assertEqual(out["results"][2]["error"], "INVALID_ARG")
        self.assertEqual(out["results"][3]["error"], "UNKNOWN_OP")

    def test_input_immutability_and_determinism(self) -> None:
        wl = {
            "config": {"num_shards": 2, "replication_factor": 1, "key_shards": {"k": 0}},
            "operations": [
                {"op": "put", "key": "k", "value": {"nested": [1, 2, 3]}},
                {"op": "get", "key": "k"},
            ],
        }
        snapshot = copy.deepcopy(wl)
        out1 = engine.run(wl)
        self.assertEqual(wl, snapshot)
        out2 = engine.run(wl)
        self.assertEqual(out1, out2)

    def test_cli_sample_workload(self) -> None:
        here = Path(__file__).resolve().parent
        sample_path = here / "sample.json"
        proc = subprocess.run(
            [sys.executable, str(here / "engine.py"), str(sample_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        parsed = json.loads(proc.stdout)
        self.assertEqual(parsed["final_state"]["commit_seq"], 4)
        self.assertEqual(parsed["final_state"]["shards"]["0"]["committed_keys"]["alpha"]["value"], "v2")
        self.assertNotIn("beta", parsed["final_state"]["shards"]["1"]["committed_keys"])


if __name__ == "__main__":
    unittest.main()
