#!/usr/bin/env python3
"""CLI pipeline Gold — ratios financiers hotel_gold."""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.config import load_config


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline Gold BelReg")
    parser.add_argument("--bce", nargs="*", help="Numéro(s) BCE")
    parser.add_argument("--incremental", action="store_true")
    parser.add_argument("--spark", action="store_true", help="spark-submit")
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()

    job = ROOT / "spark" / "gold_ratios_job.py"
    cmd = [sys.executable, str(job)]

    if args.incremental:
        cmd.append("--incremental")
    elif args.bce:
        cmd.extend(["--bce-list", *args.bce])
    else:
        parser.error("Spécifier --bce ou --incremental")

    if args.spark:
        cmd.append("--spark")
        cmd = ["spark-submit", str(job)] + cmd[2:]

    print(" ".join(cmd))
    subprocess.run(cmd, check=True)


if __name__ == "__main__":
    main()
