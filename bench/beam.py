"""Run the archived Beam baseline in an isolated working copy, preserving every archive file."""

import argparse
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

p = argparse.ArgumentParser(description=__doc__)
p.add_argument("archive", type=Path)
p.add_argument("output", type=Path)
args = p.parse_args()
base = args.archive.resolve()
if args.output.exists() or args.output.resolve().is_relative_to(base):
    p.error("Choose an unused output outside the archive")
with tempfile.TemporaryDirectory() as d:
    root = Path(d)
    for n in ("common.py", "cover.py", "fixture.py", "beam_baseline.py"):
        shutil.copy2(base / n, root / n)
    (root / "data").mkdir()
    for n in ("osv.json.gz", "projects.json", "release.json"):
        shutil.copy2(base / "data" / n, root / "data" / n)
    subprocess.run(
        [base / ".venv/bin/python", "-B", "beam_baseline.py"],
        cwd=root,
        check=True,
        env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"),
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(root / "raw/beam.json", args.output)
