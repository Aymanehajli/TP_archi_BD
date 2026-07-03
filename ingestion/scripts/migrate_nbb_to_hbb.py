#!/usr/bin/env python3
"""Migration one-shot : CSV NBB locaux → layout HDFS {bce}/hbb/."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.config import load_config
from src.nbb_ingestion import _upload_csv_to_hbb
from src.runtime import get_stores


def migrate_local_csvs(cfg: dict, dry_run: bool = False) -> dict:
    bronze_dir = Path(cfg["bronze"]["base_path"])
    csv_root = bronze_dir / "nbb" / "csvs"
    state_db, _, backend = get_stores(cfg, on_warn=print)
    if backend != "mongodb":
        print("MongoDB requis pour la migration")
        return {"migrated": 0, "errors": 0}

    stats = {"migrated": 0, "skipped": 0, "errors": 0}
    if not csv_root.exists():
        print(f"Aucun CSV trouvé sous {csv_root}")
        return stats

    for bce_dir in sorted(csv_root.iterdir()):
        if not bce_dir.is_dir():
            continue
        bce = bce_dir.name
        for csv_file in sorted(bce_dir.glob("*.csv")):
            year_str = csv_file.stem
            ref = f"{year_str}_migrated"
            filings = state_db.get_filings_done(bce)
            if any(f.get("year") == int(year_str) for f in filings):
                stats["skipped"] += 1
                continue
            if dry_run:
                print(f"  [dry-run] {bce}/hbb/{ref}.csv ← {csv_file}")
                stats["migrated"] += 1
                continue
            try:
                _upload_csv_to_hbb(csv_file, bce, ref, int(year_str), cfg, state_db)
                stats["migrated"] += 1
                print(f"  OK {bce}/{year_str}")
            except Exception as exc:
                stats["errors"] += 1
                print(f"  ERREUR {bce}/{year_str}: {exc}")

    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Migrer CSV NBB vers layout HDFS hbb/")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    cfg = load_config()
    stats = migrate_local_csvs(cfg, dry_run=args.dry_run)
    print(f"Migration terminée: {stats}")


if __name__ == "__main__":
    main()
