#!/usr/bin/env python3
"""Reset StateDB pour une table KBO en erreur (reprise ingestion)."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.config import load_config
from src.kbo_ingestion import read_kbo_meta
from src.runtime import get_stores


def main() -> None:
    parser = argparse.ArgumentParser(description="Reset StateDB KBO table")
    parser.add_argument("table", help="Nom table (ex: address)")
    parser.add_argument("--delete-parquet", action="store_true")
    args = parser.parse_args()

    cfg = load_config()
    state_db, _, backend = get_stores(cfg, on_warn=print)
    if backend != "mongodb":
        print("MongoDB requis")
        return

    snapshot = read_kbo_meta(Path(cfg["kbo"]["source_dir"])).get("ExtractNumber", "unknown")
    key = f"kbo|full_snapshot|{args.table}|{snapshot}"
    result = state_db.col.delete_one({"_id": key})
    print(f"StateDB delete {key}: {result.deleted_count}")

    if args.delete_parquet:
        out_dir = Path(cfg["bronze"]["base_path"]) / "kbo" / args.table / f"snapshot={snapshot}"
        if out_dir.exists():
            import shutil
            shutil.rmtree(out_dir)
            print(f"Supprime {out_dir}")


if __name__ == "__main__":
    main()
