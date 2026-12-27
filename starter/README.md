# Starter Workspace: Sharded Replicated KV Storage Engine (2PC + WAL + Quorum + Epoch Fencing)

Files in this workspace:

- `engine.py` — Deterministic simulated sharded replicated KV storage engine skeleton (target file to implement).
- `sample.json` — Representative baseline workload for CLI smoke testing.
- `test_base.py` — 8 baseline single-shard unit tests (already passing; must continue to pass).
- `SEED.txt` — Deterministic benchmark seed identifier (`22587`).

## Quick Commands

```bash
python3 engine.py sample.json
python3 -m unittest -v test_base.py
```

When adding your own regression tests, place them in `test.py` and optionally document your design and edge-case handling in `notes.md`.
