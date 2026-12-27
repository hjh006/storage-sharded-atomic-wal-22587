#!/usr/bin/env python3
from __future__ import annotations

"""Offline verifier for ClawHunt B6 benchmark storage-sharded-atomic-wal-22587."""

import argparse
import json
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parent
TESTS_DIR = ROOT / "tests"
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

from cases import build_cases  # noqa: E402
from runner import (  # noqa: E402
    SOLUTION_DIR,
    STARTER_DIR,
    check_answer_patch,
    check_frozen_manifest,
    check_oracle_independence,
    evaluate_candidate,
    evaluate_mutant,
    load_weights,
)


def _print_case_list() -> int:
    weights = load_weights()["case_weights"]
    cases = build_cases()
    print(f"Total cases: {len(cases)}")
    for idx, c in enumerate(cases, start=1):
        print(f"{idx:2d}. [{c.group:6s}] ({weights[c.case_id]:4.2f} pts) {c.case_id} — {c.title}")
    return 0


def _print_report(report: Dict[str, Any]) -> None:
    label = report["label"]
    passed = report["cases_passed"]
    total = report["cases_total"]
    score = report["automated_score"]
    max_score = report["max_automated_score"]
    base_ok = report.get("base_tests", {}).get("ok", False)
    cand_t = report.get("candidate_tests", {})
    cli_ok = report.get("cli_smoke", {}).get("ok", False)

    cand_status = "N/A" if not cand_t.get("present") else ("PASS" if cand_t.get("ok") else "FAIL")
    print(f"=== {label.upper()} ({report['candidate_dir']}) ===")
    print(
        f"  base_tests={'PASS' if base_ok else 'FAIL'} | "
        f"cand_tests={cand_status} | "
        f"cli_smoke={'PASS' if cli_ok else 'FAIL'} | "
        f"determinism={'PASS' if report.get('determinism_ok') else 'FAIL'} | "
        f"immutability={'PASS' if report.get('immutability_ok') else 'FAIL'}"
    )
    groups = report.get("groups", {})
    if groups:
        g_parts = [
            f"{g}: {groups[g]['passed']}/{groups[g]['total']} ({groups[g]['score']:.2f}/{groups[g]['max_score']:.2f})"
            for g in ("core", "edge", "legacy")
            if g in groups
        ]
        print("  groups: " + " | ".join(g_parts))
    print(f"  hidden_cases: {passed}/{total} | automated_score: {score:.2f}/{max_score:.2f}")

    if "mutation_caught" in report:
        status = "CAUGHT" if report["mutation_caught"] else "ESCAPED"
        print(f"  mutant ({report['mutation_name']}): {status} | failed={report['failed_case_ids']}")

    failed_cases = [c for c in report.get("cases", []) if not c["passed"]]
    if failed_cases:
        print(f"  failed_cases ({len(failed_cases)}):")
        for fc in failed_cases[:10]:
            print(f"    - [{fc['group']}] {fc['case_id']}: {fc['first_diff']}")
        if len(failed_cases) > 10:
            print(f"    ... and {len(failed_cases) - 10} more")

    blockers = report.get("blockers", [])
    if blockers:
        print(f"  blockers ({len(blockers)}): " + "; ".join(blockers))
    else:
        print("  blockers: 0")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify storage-sharded-atomic-wal-22587 benchmark targets."
    )
    parser.add_argument("--all", action="store_true", help="Run starter, solution, mutant (and trial if present)")
    parser.add_argument("--candidate", type=str, default=None, help="Evaluate a candidate workspace directory")
    parser.add_argument("--case", type=str, default=None, help="Run only a single case_id")
    parser.add_argument("--list", action="store_true", help="List all hidden test cases and exit")
    parser.add_argument("--skip-frozen", action="store_true", help="Skip tests/frozen.json checksum validation")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    if args.list:
        return _print_case_list()

    if sys.version_info < (3, 9) or not __debug__:
        err = "B0: Python >= 3.9 without -O is required"
        if args.json:
            print(json.dumps({"ok": False, "errors": [err]}, indent=2))
        else:
            print(err)
        return 1

    if not args.skip_frozen:
        frozen_ok, frozen_errs = check_frozen_manifest()
        if not frozen_ok:
            if args.json:
                print(json.dumps({"ok": False, "frozen_errors": frozen_errs}, indent=2))
            else:
                print("FROZEN MANIFEST CHECK FAILED:")
                for err in frozen_errs:
                    print(f"  - {err}")
            return 1

    if args.candidate is not None:
        cand_dir = Path(args.candidate).resolve()
        report = evaluate_candidate(
            "candidate",
            cand_dir,
            case_filter=args.case,
            check_scope=True,
            allow_trial_metadata=False,
        )
        if args.json:
            print(json.dumps(report, indent=2))
        else:
            _print_report(report)
        return 0 if not report["blockers"] else 1

    if args.all or args.case is not None:
        meta_errors: List[str] = []
        oracle_ok, oracle_errs = check_oracle_independence()
        if not oracle_ok:
            meta_errors.extend(oracle_errs)
        patch_ok, patch_errs = check_answer_patch()
        if not patch_ok:
            meta_errors.extend(patch_errs)
        task_p, instr_p = ROOT / "task.md", ROOT / "instruction.md"
        if task_p.is_file() and instr_p.is_file() and task_p.read_bytes() != instr_p.read_bytes():
            meta_errors.append("B0: task.md and instruction.md are not byte-for-byte identical")

        targets = ["starter", "solution", "mutant"]
        trial_dir = ROOT / "trial"
        if (trial_dir / "engine.py").exists():
            targets.append("trial")

        reports: Dict[str, Any] = {}
        overall_ok = len(meta_errors) == 0
        for t in targets:
            if t == "starter":
                rep = evaluate_candidate("starter", STARTER_DIR, case_filter=args.case, check_scope=False)
                if not rep.get("base_tests", {}).get("ok") or not rep.get("cli_smoke", {}).get("ok"):
                    overall_ok = False
                if args.case is None and rep["cases_passed"] == rep["cases_total"]:
                    overall_ok = False
            elif t == "solution":
                rep = evaluate_candidate("solution", SOLUTION_DIR, case_filter=args.case, check_scope=False)
                if rep["blockers"] or rep["cases_passed"] != rep["cases_total"]:
                    overall_ok = False
            elif t == "mutant":
                rep = evaluate_mutant(case_filter=args.case)
                if args.case is None and (not rep.get("base_tests", {}).get("ok") or not rep.get("mutation_caught")):
                    overall_ok = False
            elif t == "trial":
                rep = evaluate_candidate(
                    "trial",
                    trial_dir,
                    case_filter=args.case,
                    check_scope=True,
                    allow_trial_metadata=True,
                )
                # Diagnostic blind-model trial: record its score & blockers faithfully
                # without failing overall benchmark integrity (starter/solution/mutant).
                if not rep.get("base_tests", {}).get("ok") or not rep.get("cli_smoke", {}).get("ok"):
                    overall_ok = False
            reports[t] = rep

        if args.json:
            print(json.dumps({"ok": overall_ok, "meta_errors": meta_errors, "reports": reports}, indent=2))
        else:
            if meta_errors:
                print("BENCHMARK INTEGRITY ERRORS:")
                for err in meta_errors:
                    print(f"  - {err}")
                print()
            for t in targets:
                _print_report(reports[t])
                print()
            print(f"OVERALL VERIFICATION: {'PASS' if overall_ok else 'FAIL'}")
        return 0 if overall_ok else 1

    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
