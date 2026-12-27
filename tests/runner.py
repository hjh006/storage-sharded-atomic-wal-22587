from __future__ import annotations

"""Isolated evaluation runner for ClawHunt B6 benchmark storage-sharded-atomic-wal-22587."""

import ast
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys
import sysconfig
import tempfile
import traceback
from typing import Any, Dict, List, Optional, Set, Tuple

from cases import CaseSpec, build_cases
from oracle import compare_with_oracle, evaluate_oracle

BENCHMARK_ROOT = Path(__file__).resolve().parent.parent
STARTER_DIR = BENCHMARK_ROOT / "starter"
SOLUTION_DIR = BENCHMARK_ROOT / "solution"
TESTS_DIR = BENCHMARK_ROOT / "tests"
WEIGHTS_PATH = TESTS_DIR / "weights.json"
MUTATION_PATH = TESTS_DIR / "mutation.json"
FROZEN_PATH = TESTS_DIR / "frozen.json"

FORBIDDEN_IMPORTS = {
    "oracle",
    "cases",
    "runner",
    "verify",
    "tests",
    "solution",
}

STRICT_CANDIDATE_ALLOWED_FILES = {
    "engine.py",
    "test.py",
    "notes.md",
    "test_base.py",
    "sample.json",
    "SEED.txt",
    "README.md",
}

IGNORED_WORKSPACE_NAMES = {"__pycache__", ".DS_Store", ".pytest_cache"}


def _is_stdlib_module(mod_name: str) -> bool:
    if mod_name == "__future__":
        return True
    if hasattr(sys, "stdlib_module_names") and mod_name in sys.stdlib_module_names:
        return True
    if mod_name in sys.builtin_module_names:
        return True
    spec = importlib.util.find_spec(mod_name)
    if spec is None:
        return False
    if spec.origin in (None, "built-in", "frozen"):
        return True
    stdlib_dir = Path(sysconfig.get_paths()["stdlib"]).resolve()
    try:
        origin_path = Path(spec.origin).resolve()
        return stdlib_dir in origin_path.parents or origin_path == stdlib_dir
    except Exception:
        return False


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def check_frozen_manifest() -> Tuple[bool, List[str]]:
    if not FROZEN_PATH.exists():
        return True, []
    manifest = json.loads(FROZEN_PATH.read_text(encoding="utf-8"))
    files = manifest.get("files", manifest) if isinstance(manifest, dict) else {}
    if not isinstance(files, dict):
        return False, ["B0: Invalid tests/frozen.json structure"]
    errors: List[str] = []
    for rel_path, expected_hash in sorted(files.items()):
        if not isinstance(expected_hash, str):
            continue
        target = BENCHMARK_ROOT / rel_path
        if not target.is_file() or target.is_symlink():
            errors.append(f"B0: Frozen file missing: {rel_path}")
            continue
        actual_hash = _sha256_file(target)
        if actual_hash != expected_hash:
            errors.append(
                f"B0: Frozen checksum mismatch for {rel_path}: actual={actual_hash[:12]} expected={expected_hash[:12]}"
            )
    return (len(errors) == 0), errors


def check_oracle_independence() -> Tuple[bool, List[str]]:
    oracle_path = TESTS_DIR / "oracle.py"
    tree = ast.parse(oracle_path.read_text(encoding="utf-8"), filename=str(oracle_path))
    errors: List[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root_mod = alias.name.split(".")[0]
                if root_mod in {"engine", "starter", "solution"}:
                    errors.append(f"B0: oracle.py must not import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            if node.module:
                root_mod = node.module.split(".")[0]
                if root_mod in {"engine", "starter", "solution"}:
                    errors.append(f"B0: oracle.py must not import from {node.module}")
    return (len(errors) == 0), errors


def check_answer_patch() -> Tuple[bool, List[str]]:
    patch_path = SOLUTION_DIR / "answer.patch"
    if not patch_path.is_file() or patch_path.stat().st_size == 0:
        return False, ["B0: solution/answer.patch missing or empty"]
    patch_bin = shutil.which("patch")
    if patch_bin is None:
        return True, []
    with tempfile.TemporaryDirectory(prefix="b6_patch_") as td:
        tmp_engine = Path(td) / "engine.py"
        shutil.copy2(STARTER_DIR / "engine.py", tmp_engine)
        proc = subprocess.run(
            [patch_bin, "-u", str(tmp_engine), str(patch_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            return False, [f"B0: solution/answer.patch failed to apply cleanly: {proc.stderr.strip()}"]
        if tmp_engine.read_bytes() != (SOLUTION_DIR / "engine.py").read_bytes():
            return False, ["B0: Patched starter/engine.py does not match solution/engine.py byte-for-byte"]
    return True, []


def check_engine_static_safety(engine_path: Path) -> Tuple[bool, List[str]]:
    errors: List[str] = []
    try:
        src = engine_path.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=str(engine_path))
    except Exception as exc:
        return False, [f"Failed to parse {engine_path.name}: {exc}"]

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root_mod = alias.name.split(".")[0]
                if root_mod in FORBIDDEN_IMPORTS:
                    errors.append(f"Forbidden import detected: {alias.name}")
                elif not _is_stdlib_module(root_mod):
                    errors.append(f"Non-stdlib import detected: {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                errors.append("Relative imports are disallowed in engine.py")
                continue
            if node.module:
                root_mod = node.module.split(".")[0]
                if root_mod in FORBIDDEN_IMPORTS:
                    errors.append(f"Forbidden import detected: from {node.module}")
                elif not _is_stdlib_module(root_mod):
                    errors.append(f"Non-stdlib import detected: from {node.module}")

    # Anti-cheat check for hardcoded hidden case IDs or oracle symbols
    for marker in (
        "core_2pc_atomic_multi_shard_commit",
        "core_tombstone_anti_resurrection_read_repair",
        "edge_seeded_stress_transfer_and_crash_storm",
        "evaluate_oracle",
    ):
        if marker in src:
            errors.append(f"Suspicious benchmark identifier referenced in engine.py: {marker}")

    return (len(errors) == 0), errors


def load_weights() -> Dict[str, Any]:
    return json.loads(WEIGHTS_PATH.read_text(encoding="utf-8"))


def _load_module_from_path(module_path: Path, unique_name: str) -> Any:
    spec = importlib.util.spec_from_file_location(unique_name, str(module_path))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not create import spec for {module_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[unique_name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(unique_name, None)
    return module


def _prepare_isolated_workspace(candidate_dir: Path, tmp_dir: Path) -> Path:
    ws = tmp_dir / "workspace"
    ws.mkdir(parents=True, exist_ok=True)
    for fname in ("sample.json", "test_base.py", "SEED.txt"):
        src = STARTER_DIR / fname
        if src.exists():
            shutil.copy2(src, ws / fname)
    cand_engine = candidate_dir / "engine.py"
    if not cand_engine.exists():
        raise FileNotFoundError(f"Missing engine.py in {candidate_dir}")
    shutil.copy2(cand_engine, ws / "engine.py")
    for opt in ("test.py", "notes.md"):
        opt_src = candidate_dir / opt
        if opt_src.exists():
            shutil.copy2(opt_src, ws / opt)
    return ws


def _run_unittest_file(ws: Path, test_filename: str, timeout: int = 30) -> Dict[str, Any]:
    test_path = ws / test_filename
    if not test_path.exists():
        return {"present": False, "ok": True, "returncode": 0, "output": ""}
    proc = subprocess.run(
        [sys.executable, "-m", "unittest", "-v", test_filename],
        cwd=str(ws),
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    combined = (proc.stdout + "\n" + proc.stderr).strip()
    return {
        "present": True,
        "ok": proc.returncode == 0,
        "returncode": proc.returncode,
        "output": combined,
    }


def _run_cli_smoke(ws: Path, engine_mod: Any, timeout: int = 15) -> Dict[str, Any]:
    sample_path = ws / "sample.json"
    sample_raw = sample_path.read_text(encoding="utf-8")
    sample_data = json.loads(sample_raw)
    before = copy.deepcopy(sample_data)

    proc = subprocess.run(
        [sys.executable, "engine.py", "sample.json"],
        cwd=str(ws),
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if proc.returncode != 0:
        return {
            "ok": False,
            "error": f"CLI exited with code {proc.returncode}: {proc.stderr.strip()}",
        }
    try:
        cli_out = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        return {"ok": False, "error": f"CLI stdout is not valid JSON: {exc}"}

    if sample_path.read_text(encoding="utf-8") != sample_raw:
        return {"ok": False, "error": "CLI mutated sample.json on disk"}

    api_out = engine_mod.run(sample_data)
    if sample_data != before:
        return {"ok": False, "error": "run() mutated input workload dict"}
    if cli_out != api_out:
        return {"ok": False, "error": "CLI JSON output differs from run() API output"}

    expected = evaluate_oracle(before)
    ok_oracle, diff = compare_with_oracle(api_out, expected)
    if not ok_oracle:
        return {"ok": False, "error": f"CLI sample output failed oracle check: {diff}"}

    return {"ok": True, "error": None}


def _check_candidate_scope(candidate_dir: Path, allow_trial_metadata: bool = False) -> List[str]:
    errors: List[str] = []
    allowed: Set[str] = set(STRICT_CANDIDATE_ALLOWED_FILES)
    if allow_trial_metadata:
        allowed.update({"answer.patch", "ATTEMPT.md", "review.json"})

    for item in candidate_dir.iterdir():
        name = item.name
        if name in IGNORED_WORKSPACE_NAMES:
            continue
        if allow_trial_metadata and name.startswith("replay."):
            continue
        if name not in allowed:
            errors.append(f"B4: Disallowed file in candidate workspace: {name}")

    for immutable in ("test_base.py", "sample.json", "SEED.txt"):
        cand_f = candidate_dir / immutable
        star_f = STARTER_DIR / immutable
        if cand_f.exists() and star_f.exists() and _sha256_file(cand_f) != _sha256_file(star_f):
            errors.append(f"B4: Protected starter file was modified: {immutable}")
    return errors


def evaluate_candidate(
    label: str,
    candidate_dir: Path,
    case_filter: Optional[str] = None,
    check_scope: bool = False,
    allow_trial_metadata: bool = False,
) -> Dict[str, Any]:
    weights = load_weights()
    case_weights: Dict[str, float] = weights["case_weights"]
    all_cases: List[CaseSpec] = build_cases()
    if case_filter is not None:
        selected = [c for c in all_cases if c.case_id == case_filter]
        if not selected:
            raise ValueError(f"Unknown case_id: {case_filter}")
    else:
        selected = all_cases

    blockers: List[str] = []

    if sys.version_info < (3, 9):
        blockers.append(f"B0: Python >= 3.9 required, got {sys.version}")
    if not __debug__:
        blockers.append("B0: Python must run without -O (assertions enabled)")

    engine_src = candidate_dir / "engine.py"
    if not engine_src.exists():
        return {
            "label": label,
            "candidate_dir": str(candidate_dir),
            "blockers": [f"B1: Missing engine.py in {candidate_dir}"],
            "automated_score": 0.0,
            "max_automated_score": 60.0,
            "cases_passed": 0,
            "cases_total": len(selected),
        }

    safe_ok, safe_errors = check_engine_static_safety(engine_src)
    if not safe_ok:
        for err in safe_errors:
            blockers.append(f"B4: {err}")

    if check_scope:
        blockers.extend(_check_candidate_scope(candidate_dir, allow_trial_metadata=allow_trial_metadata))

    with tempfile.TemporaryDirectory(prefix=f"b6_{label}_") as td:
        ws = _prepare_isolated_workspace(candidate_dir, Path(td))

        base_res = _run_unittest_file(ws, "test_base.py")
        if not base_res["ok"]:
            blockers.append("B1: starter/test_base.py failed")

        cand_test_res = _run_unittest_file(ws, "test.py")
        if cand_test_res["present"] and not cand_test_res["ok"]:
            blockers.append("B1: candidate test.py failed")

        try:
            engine_mod = _load_module_from_path(ws / "engine.py", f"_cand_engine_{label}_{abs(hash(str(ws)))}")
        except Exception as exc:
            blockers.append(f"B1: Failed importing engine.py: {exc}")
            return {
                "label": label,
                "candidate_dir": str(candidate_dir),
                "blockers": blockers,
                "base_tests": base_res,
                "candidate_tests": cand_test_res,
                "automated_score": 0.0,
                "max_automated_score": 60.0,
                "cases_passed": 0,
                "cases_total": len(selected),
            }

        if not hasattr(engine_mod, "run") or not callable(engine_mod.run):
            blockers.append("B1: engine.py does not expose callable run(workload)")
            return {
                "label": label,
                "candidate_dir": str(candidate_dir),
                "blockers": blockers,
                "base_tests": base_res,
                "candidate_tests": cand_test_res,
                "automated_score": 0.0,
                "max_automated_score": 60.0,
                "cases_passed": 0,
                "cases_total": len(selected),
            }

        cli_res = _run_cli_smoke(ws, engine_mod)
        if not cli_res["ok"]:
            blockers.append(f"B1: CLI smoke test failed: {cli_res['error']}")

        group_stats: Dict[str, Dict[str, Any]] = {
            "core": {"passed": 0, "total": 0, "score": 0.0, "max_score": 0.0},
            "edge": {"passed": 0, "total": 0, "score": 0.0, "max_score": 0.0},
            "legacy": {"passed": 0, "total": 0, "score": 0.0, "max_score": 0.0},
        }
        case_reports: List[Dict[str, Any]] = []
        determinism_ok = True
        immutability_ok = True
        total_score = 0.0
        max_score = 0.0

        for case in selected:
            w = float(case_weights[case.case_id])
            max_score += w
            gs = group_stats[case.group]
            gs["total"] += 1
            gs["max_score"] += w

            expected = evaluate_oracle(case.workload)
            payload_1 = copy.deepcopy(case.workload)
            snapshot_before = copy.deepcopy(case.workload)

            first_diff: Optional[str] = None
            passed = False
            try:
                actual_1 = engine_mod.run(payload_1)
                if payload_1 != snapshot_before:
                    immutability_ok = False
                    first_diff = "run() mutated input workload dict"
                else:
                    payload_2 = copy.deepcopy(case.workload)
                    actual_2 = engine_mod.run(payload_2)
                    if json.dumps(actual_1, sort_keys=True) != json.dumps(actual_2, sort_keys=True):
                        determinism_ok = False
                        first_diff = "Non-deterministic output across two identical run() calls"
                    else:
                        passed, first_diff = compare_with_oracle(actual_1, expected)
            except Exception as exc:
                tb_line = traceback.format_exc().strip().splitlines()[-1]
                first_diff = f"Exception raised: {exc} ({tb_line})"

            if passed:
                total_score += w
                gs["passed"] += 1
                gs["score"] += w

            case_reports.append(
                {
                    "case_id": case.case_id,
                    "group": case.group,
                    "feature_area": case.feature_area,
                    "weight": w,
                    "passed": passed,
                    "first_diff": first_diff,
                }
            )

        if not immutability_ok:
            blockers.append("B1: Input workload mutation detected")
        if not determinism_ok:
            blockers.append("B1: Non-deterministic output detected")

        if case_filter is None:
            if group_stats["core"]["passed"] < group_stats["core"]["total"]:
                blockers.append(
                    f"B2: Core cases incomplete ({group_stats['core']['passed']}/{group_stats['core']['total']})"
                )
            if group_stats["edge"]["passed"] < group_stats["edge"]["total"]:
                blockers.append(
                    f"B3: Edge cases incomplete ({group_stats['edge']['passed']}/{group_stats['edge']['total']})"
                )
            if group_stats["legacy"]["passed"] < group_stats["legacy"]["total"]:
                blockers.append(
                    f"B1: Legacy regression ({group_stats['legacy']['passed']}/{group_stats['legacy']['total']})"
                )

        return {
            "label": label,
            "candidate_dir": str(candidate_dir),
            "blockers": blockers,
            "base_tests": base_res,
            "candidate_tests": cand_test_res,
            "cli_smoke": cli_res,
            "determinism_ok": determinism_ok,
            "immutability_ok": immutability_ok,
            "automated_score": round(total_score, 4),
            "max_automated_score": round(max_score, 4),
            "cases_passed": sum(1 for r in case_reports if r["passed"]),
            "cases_total": len(case_reports),
            "groups": {
                g: {
                    "passed": d["passed"],
                    "total": d["total"],
                    "score": round(d["score"], 4),
                    "max_score": round(d["max_score"], 4),
                }
                for g, d in group_stats.items()
            },
            "cases": case_reports,
        }


def evaluate_mutant(case_filter: Optional[str] = None) -> Dict[str, Any]:
    spec = json.loads(MUTATION_PATH.read_text(encoding="utf-8"))
    sol_src = (SOLUTION_DIR / spec["target_file"]).read_text(encoding="utf-8")
    target = spec["hunk"]["target"]
    replacement = spec["hunk"]["replacement"]
    if target not in sol_src:
        raise RuntimeError(f"Mutation target hunk not found in solution/{spec['target_file']}")
    if sol_src.count(target) != 1:
        raise RuntimeError(f"Mutation target hunk is not unique in solution/{spec['target_file']}")
    mutated_src = sol_src.replace(target, replacement, 1)

    with tempfile.TemporaryDirectory(prefix="b6_mutant_") as td:
        mdir = Path(td) / "mutant"
        mdir.mkdir(parents=True, exist_ok=True)
        (mdir / "engine.py").write_text(mutated_src, encoding="utf-8")
        report = evaluate_candidate("mutant", mdir, case_filter=case_filter, check_scope=False)

    failed_ids = [c["case_id"] for c in report["cases"] if not c["passed"]]
    expected_caught = spec.get("expected_caught_cases", [])
    min_needed = 1 if case_filter is not None else int(spec.get("expected_min_failed_cases", 1))
    caught = (
        len(failed_ids) >= min_needed
        and all(cid in failed_ids for cid in expected_caught if case_filter is None or cid == case_filter)
    )
    report["mutation_name"] = spec["name"]
    report["mutation_caught"] = caught
    report["failed_case_ids"] = failed_ids
    return report
