# Environment Specification (`storage-sharded-atomic-wal-22587`)

## Runtime Requirements
- **Python**: `>= 3.9` (tested on macOS Python 3.9+ and Linux `python:3.12-slim`)
- **Dependencies**: **Python standard library only** (`0` third-party packages)
- **Platforms**: Cross-platform (`macOS` and `Linux`); verifier never assumes Linux-only tooling or an exact Python patch version.
- **Assertions**: Must run without `-O` (`__debug__ == True`).

## Local Execution
```bash
# Run baseline tests & CLI smoke test inside starter workspace
cd starter
python3 -m unittest -v test_base.py
python3 engine.py sample.json

# Run offline benchmark verifier from repository root
cd ..
python3 verify.py --list
python3 verify.py --all --skip-frozen
python3 verify.py --candidate ./solution --skip-frozen
```

## Harbor Container Build & Run
```bash
docker build -f environment/Dockerfile -t storage-sharded-atomic-wal-22587 .
docker run --rm storage-sharded-atomic-wal-22587
```
The container copies `starter/` into `/workspace` and sets `WORKDIR /workspace`. Harbor invokes `solution/solve.sh /workspace` for the reference pass and `tests/test.sh /workspace` to evaluate a candidate workspace.
