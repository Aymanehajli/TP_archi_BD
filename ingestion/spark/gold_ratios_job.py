"""Job Spark — calcul des ratios Gold depuis HDFS {bce}/hbb/."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.config import load_config
from src.gold_ratios import build_year_entry, consolidate_gold_document
from src.pcmn_parser import parse_filing


def process_enterprise_filings(
    bce: str,
    filing_paths: list[tuple[int, str, Path]],
) -> dict | None:
    """Traite tous les CSV d'une entreprise et retourne le document Gold."""
    year_entries = []
    for year, ref, path in filing_paths:
        try:
            content = path.read_bytes()
            parsed = parse_filing(content, year=year, filename=path.name)
            if parsed.get("year") is None:
                parsed["year"] = year
            entry = build_year_entry(
                {k: parsed[k] for k in (
                    "chiffre_affaires", "achats", "variation_stocks", "ebit",
                    "resultat_net", "tresorerie", "dettes_financieres",
                    "fonds_propres", "capital_souscrit",
                )},
                year=parsed["year"],
                schema_type=parsed.get("schema_type", "abrege"),
            )
            year_entries.append(entry)
        except Exception as exc:
            print(f"  WARN {bce}/{ref}: {exc}")
    if not year_entries:
        return None
    return consolidate_gold_document(bce, year_entries)


def resolve_filing_paths(cfg: dict, bce: str, state_db) -> list[tuple[int, str, Path]]:
    """Résout les chemins locaux des CSV pour une entreprise."""
    filings = state_db.get_filings_done(bce)
    paths: list[tuple[int, str, Path]] = []
    mirror_root = Path(cfg["bronze"]["base_path"]) / "_hdfs_mirror"
    hdfs_base = cfg.get("hdfs", {}).get("base_path", "/data")

    for filing in filings:
        year = int(filing["year"])
        ref = str(filing["ref"])
        hpath = filing.get("hdfs_path", "")
        local = mirror_root / hpath.lstrip("/")
        if local.exists():
            paths.append((year, ref, local))
            continue
        legacy = Path(cfg["bronze"]["base_path"]) / "nbb" / "csvs" / bce / f"{year}.csv"
        if legacy.exists():
            paths.append((year, ref, legacy))

    hbb_dir = mirror_root / bce / "hbb"
    if hbb_dir.exists():
        for csv_file in hbb_dir.glob("*.csv"):
            year_match = None
            for f in filings:
                if f.get("ref") in csv_file.stem:
                    year_match = int(f["year"])
                    break
            if year_match is None:
                try:
                    year_match = int(csv_file.stem.split("_")[0])
                except ValueError:
                    continue
            if not any(p[2] == csv_file for p in paths):
                paths.append((year_match, csv_file.stem, csv_file))

    return paths


def run_driver_mode(cfg: dict, bce_list: list[str]) -> int:
    """Mode driver pandas (fallback sans cluster Spark)."""
    from src.runtime import get_gold_repos, require_mongo_db

    db = require_mongo_db(cfg)
    gold_repo, state_db = get_gold_repos(cfg, db)
    documents = []
    for bce in bce_list:
        paths = resolve_filing_paths(cfg, bce, state_db)
        if not paths:
            print(f"  SKIP {bce}: aucun CSV")
            continue
        doc = process_enterprise_filings(bce, paths)
        if doc:
            documents.append(doc)
            print(f"  OK {bce}: {len(doc['years'])} exercice(s)")
    if documents:
        gold_repo.bulk_upsert(documents)
        for bce in bce_list:
            state_db.mark_gold_processed(bce)
    return len(documents)


def run_spark_mode(cfg: dict, bce_list: list[str]) -> int:
    """Mode Spark — lit HDFS et upsert MongoDB."""
    from pyspark.sql import SparkSession

    from src.runtime import get_gold_repos, require_mongo_db

    namenode = cfg.get("hdfs", {}).get("namenode", "hdfs://namenode:8020")
    hdfs_base = cfg.get("hdfs", {}).get("base_path", "/data")

    spark = (
        SparkSession.builder.appName("belreg-gold-ratios")
        .config("spark.mongodb.output.uri", cfg["mongodb"]["uri"])
        .getOrCreate()
    )

    db = require_mongo_db(cfg)
    gold_repo, state_db = get_gold_repos(cfg, db)
    count = 0

    for bce in bce_list:
        hdfs_pattern = f"{namenode}{hdfs_base}/{bce}/hbb/*.csv"
        try:
            df = spark.read.csv(hdfs_pattern, sep=";", header=False, inferSchema=False)
            rows = df.collect()
            if not rows:
                paths = resolve_filing_paths(cfg, bce, state_db)
                doc = process_enterprise_filings(bce, paths)
            else:
                content_lines = [";".join(str(c) for c in row) for row in rows]
                content = "\n".join(content_lines)
                parsed = parse_filing(content)
                entry = build_year_entry(
                    {k: parsed[k] for k in (
                        "chiffre_affaires", "achats", "variation_stocks", "ebit",
                        "resultat_net", "tresorerie", "dettes_financieres",
                        "fonds_propres", "capital_souscrit",
                    )},
                    year=parsed.get("year") or 0,
                    schema_type=parsed.get("schema_type", "abrege"),
                )
                doc = consolidate_gold_document(bce, [entry])
        except Exception:
            paths = resolve_filing_paths(cfg, bce, state_db)
            doc = process_enterprise_filings(bce, paths)

        if doc:
            gold_repo.upsert(doc)
            state_db.mark_gold_processed(bce)
            count += 1
            print(f"  OK {bce}")

    spark.stop()
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Job Gold — ratios financiers")
    parser.add_argument("--bce-list", nargs="*", help="Liste BCE à traiter")
    parser.add_argument("--bce-file", help="Fichier JSON avec liste BCE")
    parser.add_argument("--incremental", action="store_true", help="Via StateDB")
    parser.add_argument("--spark", action="store_true", help="Utiliser PySpark")
    args = parser.parse_args()

    cfg = load_config()
    bce_list: list[str] = []

    if args.bce_list:
        bce_list = [b.replace(".", "") for b in args.bce_list]
    elif args.bce_file:
        bce_list = json.loads(Path(args.bce_file).read_text())
    elif args.incremental:
        from src.runtime import get_gold_repos, require_mongo_db

        db = require_mongo_db(cfg)
        gold_repo, state_db = get_gold_repos(cfg, db)
        bce_list = state_db.list_enterprises_needing_gold(gold_repo.col)
        if not bce_list:
            bce_list = state_db.list_done_enterprises()
    else:
        parser.error("Spécifier --bce-list, --bce-file ou --incremental")

    print(f"Traitement Gold: {len(bce_list)} entreprise(s)")
    if args.spark:
        count = run_spark_mode(cfg, bce_list)
    else:
        count = run_driver_mode(cfg, bce_list)
    print(f"Terminé: {count} document(s) upsertés")


if __name__ == "__main__":
    main()
