from __future__ import annotations

"""100% Independent Specification Oracle for storage-sharded-atomic-wal-22587.

Zero imports from starter/ or solution/. Models the sharded replicated KV storage
protocol directly via an abstract linearizable event log and per-node logical
durable histories (independent of binary WAL framing or engine class layout).
"""

import copy
from typing import Any, Dict, List, Optional, Set, Tuple
import zlib


def _valid_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _shard_for(key: str, num_shards: int, key_shards: Dict[str, int]) -> int:
    if key in key_shards:
        return key_shards[key] % num_shards
    return (zlib.crc32(key.encode("utf-8")) & 0xFFFFFFFF) % num_shards


def evaluate_oracle(workload: Dict[str, Any]) -> Dict[str, Any]:
    """Independently compute the canonical expected result for any workload."""
    wl = copy.deepcopy(workload)
    cfg = wl.get("config") or {}
    num_shards = int(cfg.get("num_shards", 4))
    rf = int(cfg.get("replication_factor", 3))
    quorum = rf // 2 + 1
    key_shards = {str(k): int(v) for k, v in (cfg.get("key_shards") or {}).items()}

    all_nodes: List[str] = ["coord"] + [f"s{s}-r{r}" for s in range(num_shards) for r in range(rf)]
    all_node_set: Set[str] = set(all_nodes)

    # Abstract durable log per node: list of (intact: bool, event: dict)
    durable_logs: Dict[str, List[Tuple[bool, Dict[str, Any]]]] = {nid: [] for nid in all_nodes}
    crashed: Dict[str, bool] = {nid: False for nid in all_nodes}
    part_group: Dict[str, int] = {nid: 0 for nid in all_nodes}

    # Coordinator volatile state
    coord_cseq = 0
    coord_next_cseq = 1
    coord_decisions: Dict[str, Dict[str, Any]] = {}
    coord_completed: Set[str] = set()
    coord_active_prep: Dict[str, Dict[int, Dict[str, Any]]] = {}

    # Shard metadata & replica volatile state
    shard_epoch: List[int] = [1 for _ in range(num_shards)]
    shard_leader: List[int] = [0 for _ in range(num_shards)]
    rep_epoch: Dict[str, int] = {f"s{s}-r{r}": 1 for s in range(num_shards) for r in range(rf)}
    # rep_versions[nid][key][(ep, ver)] = (commit_seq, value, tombstone)
    rep_versions: Dict[str, Dict[str, Dict[Tuple[int, int], Tuple[int, Any, bool]]]] = {
        f"s{s}-r{r}": {} for s in range(num_shards) for r in range(rf)
    }
    rep_max_ver: Dict[str, Dict[str, int]] = {
        f"s{s}-r{r}": {} for s in range(num_shards) for r in range(rf)
    }
    rep_prepared: Dict[str, Dict[str, Dict[str, Any]]] = {
        f"s{s}-r{r}": {} for s in range(num_shards) for r in range(rf)
    }

    def can_talk(a: str, b: str) -> bool:
        return (not crashed[a]) and (not crashed[b]) and (part_group[a] == part_group[b])

    def reachable_nids(sid: int, sender: str = "coord") -> List[str]:
        return [f"s{sid}-r{r}" for r in range(rf) if can_talk(sender, f"s{sid}-r{r}")]

    def log_append(nid: str, ev: Dict[str, Any], intact: bool = True) -> None:
        durable_logs[nid].append((intact, copy.deepcopy(ev)))

    def log_corrupt_tail(nid: str) -> bool:
        if not durable_logs[nid]:
            return False
        _ok, ev = durable_logs[nid][-1]
        durable_logs[nid][-1] = (False, ev)
        return True

    def put_ver(nid: str, key: str, ep: int, ver: int, cseq: int, val: Any, tomb: bool) -> bool:
        if ver > rep_max_ver[nid].get(key, 0):
            rep_max_ver[nid][key] = ver
        km = rep_versions[nid].setdefault(key, {})
        if (ep, ver) in km:
            return False
        km[(ep, ver)] = (cseq, copy.deepcopy(val), tomb)
        return True

    def best_entry(nid: str, key: str) -> Optional[Tuple[int, int, int, Any, bool]]:
        km = rep_versions[nid].get(key)
        if not km:
            return None
        ep, ver = max(km.keys())
        cseq, val, tomb = km[(ep, ver)]
        return (ep, ver, cseq, val, tomb)

    def has_lock_conflict(nid: str, key: str, tx_id: str) -> bool:
        for other_tx, rec in rep_prepared[nid].items():
            if other_tx == tx_id:
                continue
            for w in rec["writes"]:
                if w["key"] == key:
                    return True
        return False

    def crash_one(nid: str) -> None:
        nonlocal coord_cseq, coord_next_cseq
        crashed[nid] = True
        if nid == "coord":
            coord_cseq = 0
            coord_next_cseq = 1
            coord_decisions.clear()
            coord_completed.clear()
            coord_active_prep.clear()
        else:
            rep_epoch[nid] = 1
            rep_versions[nid].clear()
            rep_max_ver[nid].clear()
            rep_prepared[nid].clear()

    def replay_one(nid: str) -> int:
        nonlocal coord_cseq, coord_next_cseq
        crashed[nid] = False
        valid_events: List[Dict[str, Any]] = []
        torn = 0
        new_log: List[Tuple[bool, Dict[str, Any]]] = []
        for intact, ev in durable_logs[nid]:
            if not intact:
                torn = 1
                break
            valid_events.append(ev)
            new_log.append((True, ev))
        durable_logs[nid] = new_log

        if nid == "coord":
            coord_cseq = 0
            coord_next_cseq = 1
            coord_decisions.clear()
            coord_completed.clear()
            coord_active_prep.clear()
            for ev in valid_events:
                if ev["type"] == "DECISION":
                    coord_decisions[ev["tx_id"]] = copy.deepcopy(ev)
                    if ev["decision"] == "COMMIT" and ev["commit_seq"] > coord_cseq:
                        coord_cseq = ev["commit_seq"]
                        coord_next_cseq = coord_cseq + 1
                elif ev["type"] == "TX_COMPLETE":
                    coord_completed.add(ev["tx_id"])
            return torn

        rep_epoch[nid] = 1
        rep_versions[nid].clear()
        rep_max_ver[nid].clear()
        rep_prepared[nid].clear()
        for ev in valid_events:
            et = ev["type"]
            if et == "EPOCH":
                if ev["epoch"] > rep_epoch[nid]:
                    rep_epoch[nid] = ev["epoch"]
            elif et == "PREPARE":
                rep_prepared[nid][ev["tx_id"]] = copy.deepcopy(ev)
            elif et == "COMMIT":
                for w in ev["writes"]:
                    put_ver(nid, w["key"], ev["epoch"], w["version"], ev["commit_seq"], w["value"], w["tombstone"])
                rep_prepared[nid].pop(ev["tx_id"], None)
            elif et == "ABORT":
                rep_prepared[nid].pop(ev["tx_id"], None)
            elif et == "REPAIR":
                put_ver(nid, ev["key"], ev["epoch"], ev["version"], ev["commit_seq"], ev["value"], ev["tombstone"])
        return torn

    def apply_commit_rep(nid: str, tx_id: str, ep: int, cseq: int, writes: List[Dict[str, Any]]) -> bool:
        had_p = tx_id in rep_prepared[nid]
        changed = False
        for w in writes:
            if put_ver(nid, w["key"], ep, w["version"], cseq, w["value"], w["tombstone"]):
                changed = True
        if had_p or changed:
            log_append(
                nid,
                {
                    "type": "COMMIT",
                    "tx_id": tx_id,
                    "epoch": ep,
                    "commit_seq": cseq,
                    "writes": copy.deepcopy(writes),
                },
            )
            rep_prepared[nid].pop(tx_id, None)
            return True
        return False

    def apply_abort_rep(nid: str, tx_id: str) -> bool:
        if tx_id not in rep_prepared[nid]:
            return False
        log_append(nid, {"type": "ABORT", "tx_id": tx_id})
        rep_prepared[nid].pop(tx_id, None)
        return True

    def abort_plan(tx_id: str, plan: Dict[int, Dict[str, Any]]) -> None:
        if not plan:
            return
        if not crashed["coord"]:
            dec = {"type": "DECISION", "decision": "ABORT", "tx_id": tx_id}
            log_append("coord", dec)
            coord_decisions[tx_id] = dec
        for sid in sorted(plan.keys()):
            for nid in reachable_nids(sid, "coord"):
                apply_abort_rep(nid, tx_id)

    def quorum_read(key: str, sender: str, snap_seq: Optional[int], repair: bool) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
        sid = _shard_for(key, num_shards, key_shards)
        reach = reachable_nids(sid, sender)
        if len(reach) < quorum:
            return "QUORUM_UNAVAILABLE", None

        union: Dict[Tuple[int, int], Tuple[int, Any, bool]] = {}
        for nid in reach:
            for vk, tup in rep_versions[nid].get(key, {}).items():
                union[vk] = tup

        repaired: List[str] = []
        if repair and union:
            sorted_vks = sorted(union.keys())
            for nid in reach:
                r_map = rep_versions[nid].get(key, {})
                missing = [vk for vk in sorted_vks if vk not in r_map]
                if missing:
                    for ep, ver in missing:
                        cseq, val, tomb = union[(ep, ver)]
                        log_append(
                            nid,
                            {
                                "type": "REPAIR",
                                "key": key,
                                "epoch": ep,
                                "version": ver,
                                "commit_seq": cseq,
                                "value": copy.deepcopy(val),
                                "tombstone": tomb,
                            },
                        )
                        put_ver(nid, key, ep, ver, cseq, val, tomb)
                    repaired.append(nid)

        cands = [
            (ep, ver, tup[0], tup[1], tup[2])
            for (ep, ver), tup in union.items()
            if snap_seq is None or tup[0] <= snap_seq
        ]
        if not cands:
            return None, {
                "key": key,
                "shard": sid,
                "found": False,
                "value": None,
                "version": None,
                "epoch": None,
                "commit_seq": None,
                "repaired_replicas": repaired,
            }
        w_ep, w_ver, w_cseq, w_val, w_tomb = max(cands, key=lambda x: (x[0], x[1]))
        if w_tomb:
            return None, {
                "key": key,
                "shard": sid,
                "found": False,
                "value": None,
                "version": None,
                "epoch": None,
                "commit_seq": None,
                "repaired_replicas": repaired,
            }
        return None, {
            "key": key,
            "shard": sid,
            "found": True,
            "value": copy.deepcopy(w_val),
            "version": w_ver,
            "epoch": w_ep,
            "commit_seq": w_cseq,
            "repaired_replicas": repaired,
        }

    def parse_writes(spec: Dict[str, Any]) -> Tuple[Optional[str], Optional[Dict[int, List[Dict[str, Any]]]], Optional[Dict[int, int]], Optional[int]]:
        rw = spec.get("writes")
        if not isinstance(rw, list) or not rw:
            return "INVALID_ARG", None, None, None
        dedup: Dict[str, Dict[str, Any]] = {}
        for item in rw:
            if not isinstance(item, dict):
                return "INVALID_ARG", None, None, None
            act, k = item.get("action"), item.get("key")
            if act not in ("put", "delete") or not isinstance(k, str) or not k:
                return "INVALID_ARG", None, None, None
            if act == "put" and "value" not in item:
                return "INVALID_ARG", None, None, None
            dedup[k] = {
                "key": k,
                "action": act,
                "value": None if act == "delete" else copy.deepcopy(item["value"]),
                "tombstone": act == "delete",
            }
        g_ep = spec.get("epoch")
        if g_ep is not None and (not _valid_int(g_ep) or g_ep < 1):
            return "INVALID_ARG", None, None, None
        p_eps: Dict[int, int] = {}
        raw_eps = spec.get("epochs")
        if raw_eps is not None:
            if not isinstance(raw_eps, dict):
                return "INVALID_ARG", None, None, None
            for sk, ev in raw_eps.items():
                try:
                    sid = int(sk)
                except (TypeError, ValueError):
                    return "INVALID_ARG", None, None, None
                if not (0 <= sid < num_shards) or not _valid_int(ev) or ev < 1:
                    return "INVALID_ARG", None, None, None
                p_eps[sid] = ev
        grouped: Dict[int, List[Dict[str, Any]]] = {}
        for k in sorted(dedup.keys()):
            grouped.setdefault(_shard_for(k, num_shards, key_shards), []).append(dedup[k])
        return None, grouped, p_eps, g_ep

    def phase1(
        tx_id: str,
        grouped: Dict[int, List[Dict[str, Any]]],
        p_eps: Dict[int, int],
        g_ep: Optional[int],
        cp: Optional[str] = None,
        ct: Optional[str] = None,
    ) -> Tuple[Optional[str], Dict[int, Dict[str, Any]], List[str]]:
        sids = sorted(grouped.keys())
        plan: Dict[int, Dict[str, Any]] = {}
        mid_cut = len(sids) // 2 if len(sids) >= 2 else 0

        for idx_s, sid in enumerate(sids):
            reach = reachable_nids(sid, "coord")
            max_p = max((rep_epoch[n] for n in reach), default=0)
            exp_ep = p_eps.get(sid, g_ep)
            w_ep = exp_ep if exp_ep is not None else (max_p if reach else shard_epoch[sid])

            if reach and w_ep < max_p:
                abort_plan(tx_id, plan)
                return "STALE_EPOCH", {}, []
            if exp_ep is not None and reach and w_ep > max_p:
                abort_plan(tx_id, plan)
                return "INVALID_EPOCH", {}, []
            if len(reach) < quorum:
                abort_plan(tx_id, plan)
                return "QUORUM_UNAVAILABLE", {}, []
            for w in grouped[sid]:
                if any(has_lock_conflict(n, w["key"], tx_id) for n in reach):
                    abort_plan(tx_id, plan)
                    return "TX_CONFLICT", {}, []

            s_writes = []
            for w in grouped[sid]:
                pv = max((rep_max_ver[n].get(w["key"], 0) for n in reach), default=0)
                s_writes.append(
                    {
                        "key": w["key"],
                        "action": w["action"],
                        "value": copy.deepcopy(w["value"]),
                        "tombstone": w["tombstone"],
                        "version": pv + 1,
                    }
                )
            prep_ev = {"type": "PREPARE", "tx_id": tx_id, "shard": sid, "epoch": w_ep, "writes": s_writes}

            if cp == "torn_wal_prepare":
                if ct is not None:
                    if ct in reach:
                        for n in reach:
                            if n == ct:
                                log_append(n, prep_ev, intact=False)
                            else:
                                log_append(n, prep_ev, intact=True)
                                rep_prepared[n][tx_id] = copy.deepcopy(prep_ev)
                        crash_one(ct)
                        crash_one("coord")
                        return "CRASHED", {}, sorted([ct, "coord"])
                elif idx_s == len(sids) - 1:
                    c_list = ["coord"]
                    for n in reach:
                        log_append(n, prep_ev, intact=False)
                        crash_one(n)
                        c_list.append(n)
                    crash_one("coord")
                    return "CRASHED", {}, sorted(c_list)

            if cp == "mid_prepare" and len(sids) == 1:
                rcut = max(1, len(reach) // 2)
                for n in reach[:rcut]:
                    log_append(n, prep_ev, intact=True)
                    rep_prepared[n][tx_id] = copy.deepcopy(prep_ev)
                crash_one("coord")
                return "CRASHED", {}, ["coord"]

            for n in reach:
                log_append(n, prep_ev, intact=True)
                rep_prepared[n][tx_id] = copy.deepcopy(prep_ev)
            plan[sid] = {"epoch": w_ep, "writes": s_writes, "prepared_replicas": list(reach)}

            if cp == "mid_prepare" and len(sids) >= 2 and (idx_s + 1) == mid_cut:
                crash_one("coord")
                return "CRASHED", {}, ["coord"]

        return None, plan, []

    def phase2(
        idx: int,
        op_name: str,
        tx_id: str,
        plan: Dict[int, Dict[str, Any]],
        cp: Optional[str] = None,
        ct: Optional[str] = None,
    ) -> Dict[str, Any]:
        nonlocal coord_cseq, coord_next_cseq
        sids = sorted(plan.keys())
        c_nodes: List[str] = []

        if cp == "participant_crash_after_prepare":
            target = ct if ct is not None else plan[sids[-1]]["prepared_replicas"][-1]
            crash_one(target)
            c_nodes.append(target)

        if cp == "after_prepare_before_decision":
            crash_one("coord")
            return {
                "index": idx,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": cp,
                "crashed_nodes": ["coord"],
            }

        cseq = coord_next_cseq
        dec_ev = {
            "type": "DECISION",
            "decision": "COMMIT",
            "tx_id": tx_id,
            "commit_seq": cseq,
            "shards": {
                str(sid): {"epoch": plan[sid]["epoch"], "writes": copy.deepcopy(plan[sid]["writes"])}
                for sid in sids
            },
        }
        if cp == "torn_wal_decision":
            log_append("coord", dec_ev, intact=False)
            crash_one("coord")
            return {
                "index": idx,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": cp,
                "crashed_nodes": ["coord"],
            }

        log_append("coord", dec_ev, intact=True)
        coord_decisions[tx_id] = copy.deepcopy(dec_ev)
        coord_cseq = cseq
        coord_next_cseq = cseq + 1
        coord_active_prep.pop(tx_id, None)

        if cp == "after_decision_before_apply":
            crash_one("coord")
            return {
                "index": idx,
                "op": op_name,
                "ok": False,
                "tx_id": tx_id,
                "error": "CRASHED",
                "crash_point": cp,
                "crashed_nodes": ["coord"],
            }

        s_cut = len(sids) // 2 if (cp == "mid_apply" and len(sids) >= 2) else len(sids)
        all_q = True
        applied_list: List[Dict[str, Any]] = []

        for s_i, sid in enumerate(sids):
            if cp == "mid_apply" and len(sids) >= 2 and s_i >= s_cut:
                crash_one("coord")
                return {
                    "index": idx,
                    "op": op_name,
                    "ok": False,
                    "tx_id": tx_id,
                    "error": "CRASHED",
                    "crash_point": cp,
                    "crashed_nodes": ["coord"],
                }
            sp = plan[sid]
            pset = set(sp["prepared_replicas"])
            targets = [n for n in reachable_nids(sid, "coord") if n in pset]
            if cp == "mid_apply" and len(sids) == 1:
                rcut = max(1, len(targets) // 2)
                for n in targets[:rcut]:
                    apply_commit_rep(n, tx_id, sp["epoch"], cseq, sp["writes"])
                crash_one("coord")
                return {
                    "index": idx,
                    "op": op_name,
                    "ok": False,
                    "tx_id": tx_id,
                    "error": "CRASHED",
                    "crash_point": cp,
                    "crashed_nodes": ["coord"],
                }
            for n in targets:
                apply_commit_rep(n, tx_id, sp["epoch"], cseq, sp["writes"])
            if len(targets) < quorum:
                all_q = False
            for w in sp["writes"]:
                applied_list.append(
                    {
                        "key": w["key"],
                        "shard": sid,
                        "action": w["action"],
                        "version": w["version"],
                        "epoch": sp["epoch"],
                    }
                )

        if all_q:
            log_append("coord", {"type": "TX_COMPLETE", "tx_id": tx_id})
            coord_completed.add(tx_id)

        res: Dict[str, Any] = {
            "index": idx,
            "op": op_name,
            "ok": True,
            "tx_id": tx_id,
            "commit_seq": cseq,
            "shards": sids,
            "applied": applied_list,
        }
        if c_nodes:
            res["crashed_nodes"] = sorted(c_nodes)
        return res

    valid_batch_cps = {
        "mid_prepare",
        "torn_wal_prepare",
        "after_prepare_before_decision",
        "torn_wal_decision",
        "after_decision_before_apply",
        "mid_apply",
        "participant_crash_after_prepare",
    }
    valid_commit_cps = {"torn_wal_decision", "after_decision_before_apply", "mid_apply"}

    results: List[Dict[str, Any]] = []
    for idx, spec in enumerate(wl.get("operations") or []):
        op = spec.get("op")
        if not isinstance(op, str):
            results.append({"index": idx, "op": str(op), "ok": False, "error": "INVALID_ARG"})
            continue

        if op in ("put", "delete"):
            is_del = op == "delete"
            key = spec.get("key")
            if not isinstance(key, str) or not key or (not is_del and "value" not in spec):
                results.append({"index": idx, "op": op, "ok": False, "error": "INVALID_ARG"})
                continue
            exp_ep = spec.get("epoch")
            if exp_ep is not None and (not _valid_int(exp_ep) or exp_ep < 1):
                results.append({"index": idx, "op": op, "ok": False, "error": "INVALID_ARG"})
                continue
            via_r = spec.get("via_replica")
            if via_r is not None and (not _valid_int(via_r) or not (0 <= via_r < rf)):
                results.append({"index": idx, "op": op, "ok": False, "error": "INVALID_ARG"})
                continue
            tx_id = spec.get("tx_id")
            if tx_id is None:
                tx_id = f"tx-{idx}"
            elif not isinstance(tx_id, str) or not tx_id:
                results.append({"index": idx, "op": op, "ok": False, "error": "INVALID_ARG"})
                continue

            sid = _shard_for(key, num_shards, key_shards)
            if via_r is None:
                if crashed["coord"]:
                    results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "COORDINATOR_DOWN"})
                    continue
                sender = "coord"
            else:
                sender = f"s{sid}-r{via_r}"
                if crashed[sender]:
                    results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "NODE_DOWN"})
                    continue

            reach = reachable_nids(sid, sender)
            max_p = max((rep_epoch[n] for n in reach), default=0)
            if exp_ep is not None:
                w_ep = exp_ep
            elif via_r is not None:
                w_ep = rep_epoch[sender]
            else:
                w_ep = max_p if reach else shard_epoch[sid]

            if reach and w_ep < max_p:
                if via_r is not None and rep_epoch[sender] < max_p:
                    rep_epoch[sender] = max_p
                    log_append(sender, {"type": "EPOCH", "shard": sid, "epoch": max_p, "leader": shard_leader[sid]})
                results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "STALE_EPOCH"})
                continue
            if exp_ep is not None and reach and w_ep > max_p:
                results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "INVALID_EPOCH"})
                continue
            if len(reach) < quorum:
                results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "QUORUM_UNAVAILABLE"})
                continue
            if crashed["coord"]:
                results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "COORDINATOR_DOWN"})
                continue
            if not can_talk(sender, "coord"):
                results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "QUORUM_UNAVAILABLE"})
                continue
            if tx_id in coord_decisions or tx_id in coord_active_prep:
                results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "DUPLICATE_TX"})
                continue
            if any(has_lock_conflict(n, key, tx_id) for n in reach):
                results.append({"index": idx, "op": op, "ok": False, "key": key, "shard": sid, "error": "TX_CONFLICT"})
                continue

            new_ver = max((rep_max_ver[n].get(key, 0) for n in reach), default=0) + 1
            existed = False
            if is_del:
                best = None
                for n in reach:
                    be = best_entry(n, key)
                    if be is not None and (best is None or (be[0], be[1]) > (best[0], best[1])):
                        best = be
                existed = best is not None and not best[4]

            val = None if is_del else copy.deepcopy(spec["value"])
            w_item = {"key": key, "action": op, "value": val, "tombstone": is_del, "version": new_ver}
            prep_ev = {"type": "PREPARE", "tx_id": tx_id, "shard": sid, "epoch": w_ep, "writes": [w_item]}
            for n in reach:
                log_append(n, prep_ev)
                rep_prepared[n][tx_id] = copy.deepcopy(prep_ev)

            cseq = coord_next_cseq
            dec_ev = {
                "type": "DECISION",
                "decision": "COMMIT",
                "tx_id": tx_id,
                "commit_seq": cseq,
                "shards": {str(sid): {"epoch": w_ep, "writes": [copy.deepcopy(w_item)]}},
            }
            log_append("coord", dec_ev)
            coord_decisions[tx_id] = dec_ev
            coord_cseq = cseq
            coord_next_cseq = cseq + 1
            for n in reach:
                apply_commit_rep(n, tx_id, w_ep, cseq, [w_item])
            log_append("coord", {"type": "TX_COMPLETE", "tx_id": tx_id})
            coord_completed.add(tx_id)

            out = {
                "index": idx,
                "op": op,
                "ok": True,
                "key": key,
                "shard": sid,
                "version": new_ver,
                "epoch": w_ep,
                "commit_seq": cseq,
                "written_replicas": reach,
            }
            if is_del:
                out["existed"] = existed
            results.append(out)

        elif op == "get":
            key = spec.get("key")
            snap_seq = spec.get("snapshot_seq")
            repair = spec.get("read_repair", True)
            via_r = spec.get("via_replica")
            if (
                not isinstance(key, str) or not key
                or (snap_seq is not None and (not _valid_int(snap_seq) or snap_seq < 0))
                or not isinstance(repair, bool)
                or (via_r is not None and (not _valid_int(via_r) or not (0 <= via_r < rf)))
            ):
                results.append({"index": idx, "op": "get", "ok": False, "error": "INVALID_ARG"})
                continue
            sid = _shard_for(key, num_shards, key_shards)
            if via_r is None:
                if crashed["coord"]:
                    results.append({"index": idx, "op": "get", "ok": False, "key": key, "shard": sid, "error": "COORDINATOR_DOWN"})
                    continue
                sender = "coord"
            else:
                sender = f"s{sid}-r{via_r}"
                if crashed[sender]:
                    results.append({"index": idx, "op": "get", "ok": False, "key": key, "shard": sid, "error": "NODE_DOWN"})
                    continue
            err, res = quorum_read(key, sender, snap_seq, repair)
            if err is not None or res is None:
                results.append({"index": idx, "op": "get", "ok": False, "key": key, "shard": sid, "error": err})
            else:
                out = {"index": idx, "op": "get", "ok": True}
                out.update(res)
                results.append(out)

        elif op == "batch_get":
            keys = spec.get("keys")
            snap_seq = spec.get("snapshot_seq")
            repair = spec.get("read_repair", True)
            if (
                not isinstance(keys, list) or not keys or not all(isinstance(k, str) and k for k in keys)
                or (snap_seq is not None and (not _valid_int(snap_seq) or snap_seq < 0))
                or not isinstance(repair, bool)
            ):
                results.append({"index": idx, "op": "batch_get", "ok": False, "error": "INVALID_ARG"})
                continue
            if crashed["coord"]:
                results.append({"index": idx, "op": "batch_get", "ok": False, "error": "COORDINATOR_DOWN"})
                continue
            needed = sorted({_shard_for(k, num_shards, key_shards) for k in keys})
            if any(len(reachable_nids(sid, "coord")) < quorum for sid in needed):
                results.append({"index": idx, "op": "batch_get", "ok": False, "error": "QUORUM_UNAVAILABLE"})
                continue
            items = []
            rep_set: Set[str] = set()
            for k in keys:
                _err, res = quorum_read(k, "coord", snap_seq, repair)
                assert res is not None
                for rn in res.pop("repaired_replicas"):
                    rep_set.add(rn)
                items.append(res)
            results.append({"index": idx, "op": "batch_get", "ok": True, "items": items, "repaired_replicas": sorted(rep_set)})

        elif op == "batch_write":
            tx_id = spec.get("tx_id")
            if tx_id is None:
                tx_id = f"tx-{idx}"
            elif not isinstance(tx_id, str) or not tx_id:
                results.append({"index": idx, "op": "batch_write", "ok": False, "error": "INVALID_ARG"})
                continue
            cp = spec.get("crash_point")
            if cp is not None and cp not in valid_batch_cps:
                results.append({"index": idx, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "INVALID_ARG"})
                continue
            ct = spec.get("crash_target")
            if ct is not None and (not isinstance(ct, str) or ct not in all_node_set or ct == "coord"):
                results.append({"index": idx, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "INVALID_ARG"})
                continue
            err, grouped, p_eps, g_ep = parse_writes(spec)
            if err is not None or grouped is None or p_eps is None:
                results.append({"index": idx, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": err})
                continue
            if crashed["coord"]:
                results.append({"index": idx, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "COORDINATOR_DOWN"})
                continue
            if tx_id in coord_decisions or tx_id in coord_active_prep:
                results.append({"index": idx, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "DUPLICATE_TX"})
                continue
            if ct is not None:
                ct_sid = int(ct.split("-")[0][1:])
                if ct_sid not in grouped or not can_talk("coord", ct):
                    results.append({"index": idx, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": "INVALID_ARG"})
                    continue
            p1_err, plan, p1_crashed = phase1(tx_id, grouped, p_eps, g_ep, cp, ct)
            if p1_err is not None:
                r = {"index": idx, "op": "batch_write", "ok": False, "tx_id": tx_id, "error": p1_err}
                if p1_err == "CRASHED":
                    r["crash_point"] = cp
                    r["crashed_nodes"] = p1_crashed
                results.append(r)
            else:
                results.append(phase2(idx, "batch_write", tx_id, plan, cp, ct))

        elif op == "prepare_tx":
            tx_id = spec.get("tx_id")
            if not isinstance(tx_id, str) or not tx_id:
                results.append({"index": idx, "op": "prepare_tx", "ok": False, "error": "INVALID_ARG"})
                continue
            err, grouped, p_eps, g_ep = parse_writes(spec)
            if err is not None or grouped is None or p_eps is None:
                results.append({"index": idx, "op": "prepare_tx", "ok": False, "tx_id": tx_id, "error": err})
                continue
            if crashed["coord"]:
                results.append({"index": idx, "op": "prepare_tx", "ok": False, "tx_id": tx_id, "error": "COORDINATOR_DOWN"})
                continue
            if tx_id in coord_decisions or tx_id in coord_active_prep:
                results.append({"index": idx, "op": "prepare_tx", "ok": False, "tx_id": tx_id, "error": "DUPLICATE_TX"})
                continue
            p1_err, plan, _ = phase1(tx_id, grouped, p_eps, g_ep)
            if p1_err is not None:
                results.append({"index": idx, "op": "prepare_tx", "ok": False, "tx_id": tx_id, "error": p1_err})
            else:
                coord_active_prep[tx_id] = plan
                lkeys = sorted(w["key"] for sid in plan for w in plan[sid]["writes"])
                results.append({"index": idx, "op": "prepare_tx", "ok": True, "tx_id": tx_id, "shards": sorted(plan.keys()), "locked_keys": lkeys})

        elif op == "commit_tx":
            tx_id = spec.get("tx_id")
            if not isinstance(tx_id, str) or not tx_id:
                results.append({"index": idx, "op": "commit_tx", "ok": False, "error": "INVALID_ARG"})
                continue
            cp = spec.get("crash_point")
            if cp is not None and cp not in valid_commit_cps:
                results.append({"index": idx, "op": "commit_tx", "ok": False, "tx_id": tx_id, "error": "INVALID_ARG"})
                continue
            if crashed["coord"]:
                results.append({"index": idx, "op": "commit_tx", "ok": False, "tx_id": tx_id, "error": "COORDINATOR_DOWN"})
                continue
            if tx_id not in coord_active_prep:
                dec = coord_decisions.get(tx_id)
                if dec is not None:
                    code = "TX_ALREADY_COMMITTED" if dec["decision"] == "COMMIT" else "TX_ALREADY_ABORTED"
                else:
                    code = "TX_NOT_FOUND"
                results.append({"index": idx, "op": "commit_tx", "ok": False, "tx_id": tx_id, "error": code})
                continue
            results.append(phase2(idx, "commit_tx", tx_id, coord_active_prep[tx_id], cp))

        elif op == "abort_tx":
            tx_id = spec.get("tx_id")
            if not isinstance(tx_id, str) or not tx_id:
                results.append({"index": idx, "op": "abort_tx", "ok": False, "error": "INVALID_ARG"})
                continue
            if crashed["coord"]:
                results.append({"index": idx, "op": "abort_tx", "ok": False, "tx_id": tx_id, "error": "COORDINATOR_DOWN"})
                continue
            if tx_id not in coord_active_prep:
                dec = coord_decisions.get(tx_id)
                if dec is not None:
                    code = "TX_ALREADY_COMMITTED" if dec["decision"] == "COMMIT" else "TX_ALREADY_ABORTED"
                else:
                    code = "TX_NOT_FOUND"
                results.append({"index": idx, "op": "abort_tx", "ok": False, "tx_id": tx_id, "error": code})
                continue
            plan = coord_active_prep.pop(tx_id)
            abort_plan(tx_id, plan)
            rkeys = sorted(w["key"] for sid in plan for w in plan[sid]["writes"])
            results.append({"index": idx, "op": "abort_tx", "ok": True, "tx_id": tx_id, "shards": sorted(plan.keys()), "released_keys": rkeys})

        elif op == "crash":
            nodes = spec.get("nodes")
            if not isinstance(nodes, list) or not nodes or not all(isinstance(n, str) and n in all_node_set for n in nodes):
                results.append({"index": idx, "op": "crash", "ok": False, "error": "INVALID_ARG"})
                continue
            un = sorted(set(nodes))
            for n in un:
                crash_one(n)
            results.append({"index": idx, "op": "crash", "ok": True, "crashed_nodes": un})

        elif op == "corrupt_wal":
            nid = spec.get("node")
            mode = spec.get("mode", "truncate_tail")
            nbytes = spec.get("bytes", 4 if mode == "truncate_tail" else 1)
            if (
                not isinstance(nid, str) or nid not in all_node_set
                or mode not in ("truncate_tail", "flip_byte")
                or not _valid_int(nbytes) or nbytes < 1
            ):
                results.append({"index": idx, "op": "corrupt_wal", "ok": False, "error": "INVALID_ARG"})
                continue
            did = log_corrupt_tail(nid)
            results.append({"index": idx, "op": "corrupt_wal", "ok": True, "node": nid, "mode": mode, "corrupted": did})

        elif op == "recover":
            req = spec.get("nodes")
            if req is not None:
                if not isinstance(req, list) or not all(isinstance(n, str) and n in all_node_set for n in req):
                    results.append({"index": idx, "op": "recover", "ok": False, "error": "INVALID_ARG"})
                    continue
                cands = sorted(set(req))
            else:
                cands = sorted(n for n in all_nodes if crashed[n])

            ordered = (["coord"] if "coord" in cands else []) + [n for n in cands if n != "coord"]
            rec_nodes: List[str] = []
            torn_count = 0
            for n in ordered:
                if crashed[n]:
                    torn_count += replay_one(n)
                    rec_nodes.append(n)

            rfwd: Set[str] = set()
            rbak: Set[str] = set()
            if not crashed["coord"]:
                pending = sorted(
                    (
                        (d["commit_seq"], tid, d)
                        for tid, d in coord_decisions.items()
                        if d["decision"] == "COMMIT" and tid not in coord_completed
                    ),
                    key=lambda x: x[0],
                )
                for cseq, tid, dec in pending:
                    all_q = True
                    for s_str in sorted(dec["shards"].keys(), key=lambda x: int(x)):
                        sid = int(s_str)
                        si = dec["shards"][s_str]
                        ep, writes = si["epoch"], si["writes"]
                        reach = reachable_nids(sid, "coord")
                        ok_reps = 0
                        for n in reach:
                            if apply_commit_rep(n, tid, ep, cseq, writes):
                                rfwd.add(tid)
                            if all((ep, w["version"]) in rep_versions[n].get(w["key"], {}) for w in writes):
                                ok_reps += 1
                        if ok_reps < quorum:
                            all_q = False
                    if all_q:
                        log_append("coord", {"type": "TX_COMPLETE", "tx_id": tid})
                        coord_completed.add(tid)

                for sid in range(num_shards):
                    for n in reachable_nids(sid, "coord"):
                        for tid in sorted(list(rep_prepared[n].keys())):
                            dec = coord_decisions.get(tid)
                            if dec is not None and dec["decision"] == "COMMIT":
                                si = dec["shards"].get(str(sid))
                                if si is not None:
                                    apply_commit_rep(n, tid, si["epoch"], dec["commit_seq"], si["writes"])
                                    rfwd.add(tid)
                                else:
                                    apply_abort_rep(n, tid)
                                    rbak.add(tid)
                            elif dec is not None and dec["decision"] == "ABORT":
                                apply_abort_rep(n, tid)
                                rbak.add(tid)
                            elif tid not in coord_active_prep:
                                adec = {"type": "DECISION", "decision": "ABORT", "tx_id": tid}
                                log_append("coord", adec)
                                coord_decisions[tid] = adec
                                apply_abort_rep(n, tid)
                                rbak.add(tid)

            results.append(
                {
                    "index": idx,
                    "op": "recover",
                    "ok": True,
                    "recovered_nodes": sorted(rec_nodes),
                    "torn_records_discarded": torn_count,
                    "rolled_forward": sorted(rfwd),
                    "rolled_back": sorted(rbak),
                }
            )

        elif op == "partition":
            iso = spec.get("isolated")
            grps = spec.get("groups")
            if (iso is None) == (grps is None):
                results.append({"index": idx, "op": "partition", "ok": False, "error": "INVALID_ARG"})
                continue
            new_p = {n: 0 for n in all_nodes}
            bad = False
            if iso is not None:
                if not isinstance(iso, list) or not iso or not all(isinstance(n, str) and n in all_node_set for n in iso):
                    bad = True
                else:
                    for n in iso:
                        new_p[n] = 1
            else:
                if not isinstance(grps, list) or not grps:
                    bad = True
                else:
                    seen: Set[str] = set()
                    for gi, g in enumerate(grps):
                        if not isinstance(g, list) or not g:
                            bad = True
                            break
                        for n in g:
                            if not isinstance(n, str) or n not in all_node_set or n in seen:
                                bad = True
                                break
                            seen.add(n)
                            new_p[n] = gi
                        if bad:
                            break
            if bad:
                results.append({"index": idx, "op": "partition", "ok": False, "error": "INVALID_ARG"})
                continue
            part_group = new_p
            by_g: Dict[int, List[str]] = {}
            for n, gid in part_group.items():
                by_g.setdefault(gid, []).append(n)
            canon = sorted((sorted(m) for m in by_g.values()), key=lambda g: g[0])
            results.append({"index": idx, "op": "partition", "ok": True, "groups": canon})

        elif op == "heal":
            for n in part_group:
                part_group[n] = 0
            results.append({"index": idx, "op": "heal", "ok": True})

        elif op == "elect_leader":
            sid = spec.get("shard")
            rid = spec.get("replica")
            req_ep = spec.get("epoch")
            if (
                not _valid_int(sid) or not _valid_int(rid)
                or not (0 <= sid < num_shards) or not (0 <= rid < rf)
                or (req_ep is not None and (not _valid_int(req_ep) or req_ep < 1))
            ):
                results.append({"index": idx, "op": "elect_leader", "ok": False, "error": "INVALID_ARG"})
                continue
            cand = f"s{sid}-r{rid}"
            if crashed[cand]:
                results.append({"index": idx, "op": "elect_leader", "ok": False, "shard": sid, "error": "NODE_DOWN"})
                continue
            reach = reachable_nids(sid, cand)
            if len(reach) < quorum:
                results.append({"index": idx, "op": "elect_leader", "ok": False, "shard": sid, "error": "QUORUM_UNAVAILABLE"})
                continue
            max_p = max(rep_epoch[n] for n in reach)
            if req_ep is not None:
                if req_ep <= max_p:
                    results.append({"index": idx, "op": "elect_leader", "ok": False, "shard": sid, "error": "STALE_EPOCH"})
                    continue
                new_ep = req_ep
            else:
                new_ep = max_p + 1
            for n in reach:
                rep_epoch[n] = new_ep
                log_append(n, {"type": "EPOCH", "shard": sid, "epoch": new_ep, "leader": rid})

            all_k: Set[str] = set()
            for n in reach:
                all_k.update(rep_versions[n].keys())
            for k in sorted(all_k):
                union: Dict[Tuple[int, int], Tuple[int, Any, bool]] = {}
                for n in reach:
                    for vk, tup in rep_versions[n].get(k, {}).items():
                        union[vk] = tup
                for n in reach:
                    rmap = rep_versions[n].get(k, {})
                    for ep, ver in sorted(union.keys()):
                        if (ep, ver) not in rmap:
                            cseq, val, tomb = union[(ep, ver)]
                            log_append(
                                n,
                                {
                                    "type": "REPAIR",
                                    "key": k,
                                    "epoch": ep,
                                    "version": ver,
                                    "commit_seq": cseq,
                                    "value": copy.deepcopy(val),
                                    "tombstone": tomb,
                                },
                            )
                            put_ver(n, k, ep, ver, cseq, val, tomb)

            if new_ep > shard_epoch[sid]:
                shard_epoch[sid] = new_ep
                shard_leader[sid] = rid
            results.append({"index": idx, "op": "elect_leader", "ok": True, "shard": sid, "leader": rid, "epoch": new_ep, "quorum_replicas": reach})

        elif op == "inspect_replica":
            sid, rid = spec.get("shard"), spec.get("replica")
            if not _valid_int(sid) or not _valid_int(rid) or not (0 <= sid < num_shards) or not (0 <= rid < rf):
                results.append({"index": idx, "op": "inspect_replica", "ok": False, "error": "INVALID_ARG"})
                continue
            nid = f"s{sid}-r{rid}"
            if crashed[nid]:
                results.append({"index": idx, "op": "inspect_replica", "ok": True, "node": nid, "crashed": True, "promised_epoch": None, "active_locks": [], "keys": {}})
                continue
            locks = sorted({w["key"] for rec in rep_prepared[nid].values() for w in rec["writes"]})
            kout: Dict[str, Any] = {}
            for k in sorted(rep_versions[nid].keys()):
                be = best_entry(nid, k)
                if be is not None:
                    kout[k] = {"value": copy.deepcopy(be[3]), "tombstone": be[4], "version": be[1], "epoch": be[0], "commit_seq": be[2]}
            results.append({"index": idx, "op": "inspect_replica", "ok": True, "node": nid, "crashed": False, "promised_epoch": rep_epoch[nid], "active_locks": locks, "keys": kout})

        else:
            results.append({"index": idx, "op": op, "ok": False, "error": "UNKNOWN_OP"})

    shards_final: Dict[str, Any] = {}
    for sid in range(num_shards):
        live = [f"s{sid}-r{r}" for r in range(rf) if not crashed[f"s{sid}-r{r}"]]
        locks = sorted({w["key"] for n in live for rec in rep_prepared[n].values() for w in rec["writes"]})
        best_k: Dict[str, Tuple[int, int, int, Any, bool]] = {}
        for n in live:
            for k in rep_versions[n]:
                be = best_entry(n, k)
                if be is None:
                    continue
                prev = best_k.get(k)
                if prev is None or (be[0], be[1]) > (prev[0], prev[1]):
                    best_k[k] = be
        committed = {
            k: {"value": copy.deepcopy(be[3]), "version": be[1], "epoch": be[0], "commit_seq": be[2]}
            for k, be in sorted(best_k.items())
            if not be[4]
        }
        shards_final[str(sid)] = {
            "epoch": shard_epoch[sid],
            "leader": shard_leader[sid],
            "active_locks": locks,
            "committed_keys": committed,
        }

    return {
        "results": results,
        "final_state": {
            "commit_seq": None if crashed["coord"] else coord_cseq,
            "shards": shards_final,
        },
    }


def _find_first_diff(actual: Any, expected: Any, path: str = "$") -> Optional[str]:
    if type(actual) is not type(expected):
        return f"{path}: type mismatch actual={type(actual).__name__}({actual!r}) expected={type(expected).__name__}({expected!r})"
    if isinstance(expected, dict):
        a_keys = set(actual.keys())
        e_keys = set(expected.keys())
        if a_keys != e_keys:
            missing = sorted(e_keys - a_keys)
            extra = sorted(a_keys - e_keys)
            return f"{path}: key mismatch missing={missing} extra={extra}"
        for k in sorted(expected.keys()):
            d = _find_first_diff(actual[k], expected[k], f"{path}.{k}")
            if d is not None:
                return d
        return None
    if isinstance(expected, list):
        if len(actual) != len(expected):
            return f"{path}: list length mismatch actual={len(actual)} expected={len(expected)}"
        for i, (av, ev) in enumerate(zip(actual, expected)):
            d = _find_first_diff(av, ev, f"{path}[{i}]")
            if d is not None:
                return d
        return None
    if actual != expected:
        return f"{path}: value mismatch actual={actual!r} expected={expected!r}"
    return None


def compare_with_oracle(actual: Any, expected: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    if not isinstance(actual, dict):
        return False, f"$: expected dict result, got {type(actual).__name__}"
    diff = _find_first_diff(actual, expected, "$")
    return (diff is None), diff
