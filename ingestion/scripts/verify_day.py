#!/usr/bin/env python3
"""Vérification jour par jour — gates J1/J2/J3 avec message OK JOUR N."""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pyarrow.parquet as pq
import requests

from src.config import load_config
from src.db.mongodb import IngestionState, MongoClientFactory, StateDB
from src.kbo_ingestion import read_kbo_meta

CRITICAL_KBO_TABLES = ["enterprise", "denomination", "address", "activity", "contact", "code"]


def _available_kbo_tables(cfg: dict) -> list[str]:
    """Tables critiques presentes dans le dump KBO source."""
    source = Path(cfg["kbo"]["source_dir"])
    from src.kbo_ingestion import KBO_TABLE_FILES

    return [t for t in CRITICAL_KBO_TABLES if (source / KBO_TABLE_FILES[t]).exists()]


DEMO_MIN_ENTERPRISES = 5000
BANNER = "=" * 40


class CheckResult:
    def __init__(self):
        self.failures: list[str] = []
        self.warnings: list[str] = []

    def ok(self, cond: bool, msg: str, warn: bool = False) -> None:
        if cond:
            print(f"  [OK] {msg}")
        elif warn:
            self.warnings.append(msg)
            print(f"  [WARN] {msg}")
        else:
            self.failures.append(msg)
            print(f"  [FAIL] {msg}")

    def passed(self) -> bool:
        return len(self.failures) == 0


def _snapshot_id(cfg: dict) -> str:
    meta = read_kbo_meta(Path(cfg["kbo"]["source_dir"]))
    return meta.get("ExtractNumber", "unknown")


def _mongo_db(cfg: dict):
    factory = MongoClientFactory(cfg["mongodb"]["uri"], cfg["mongodb"]["database"])
    factory.client.admin.command("ping")
    return factory.db


def _run_script(script: str) -> tuple[bool, str]:
    proc = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / script)],
        capture_output=True,
        text=True,
        cwd=str(ROOT),
    )
    out = proc.stdout + proc.stderr
    return proc.returncode == 0, out


def verify_day1(cfg: dict, demo_min: int = DEMO_MIN_ENTERPRISES) -> CheckResult:
    result = CheckResult()
    source = Path(cfg["kbo"]["source_dir"])
    bronze = Path(cfg["bronze"]["base_path"])

    result.ok(source.exists(), f"Source KBO: {source}")
    result.ok((source / "enterprise.csv").exists(), "enterprise.csv present")

    snapshot = _snapshot_id(cfg)
    available = _available_kbo_tables(cfg)
    if len(available) < len(CRITICAL_KBO_TABLES):
        missing = set(CRITICAL_KBO_TABLES) - set(available)
        print(f"  [WARN] CSV KBO manquants: {', '.join(sorted(missing))}")

    for table in available:
        parquet_dir = bronze / "kbo" / table / f"snapshot={snapshot}"
        files = list(parquet_dir.glob("*.parquet")) if parquet_dir.exists() else []
        result.ok(len(files) > 0, f"Parquet bronze {table}: {len(files)} fichier(s)")

    try:
        db = _mongo_db(cfg)
        state_col = db[cfg["mongodb"]["state_collection"]]
        for table in available:
            doc = state_col.find_one({"_id": f"kbo|full_snapshot|{table}|{snapshot}"})
            if doc:
                result.ok(doc.get("status") == "done", f"StateDB {table}: {doc.get('status')}")
            else:
                result.ok(False, f"StateDB {table}: absent")

        ent_count = db[cfg["mongodb"]["enterprises_collection"]].count_documents({})
        result.ok(ent_count >= demo_min, f"Catalogue enterprises: {ent_count:,} (min {demo_min})")
    except Exception as exc:
        result.ok(False, f"MongoDB: {exc}")

    passed, out = _run_script("test_pipeline.py")
    result.ok(passed, "test_pipeline.py 5/5")
    if not passed:
        for line in out.strip().splitlines()[-6:]:
            print(f"    {line}")

    return result


def verify_day2(cfg: dict) -> CheckResult:
    result = CheckResult()
    passed, out = _run_script("test_silver_pipeline.py")
    result.ok(passed, "test_silver_pipeline.py 4/4")
    if not passed:
        for line in out.strip().splitlines()[-5:]:
            print(f"    {line}")

    try:
        db = _mongo_db(cfg)
        finale = db[cfg["mongodb"]["finale_collection"]].count_documents({})
        silver = db[cfg["mongodb"]["silver_collection"]].count_documents({})
        result.ok(finale > 0, f"enterprise_finale: {finale:,}")
        result.ok(silver > 0, f"enterprise_silver: {silver:,}")

        labeled = db[cfg["mongodb"]["silver_collection"]].find_one(
            {"StatusLabel": {"$exists": True, "$ne": None}},
            {"_id": 0, "EnterpriseNumber": 1, "StatusLabel": 1},
        )
        has_activity = (Path(cfg["kbo"]["source_dir"]) / "activity.csv").exists()
        if has_activity:
            labeled_nace = db[cfg["mongodb"]["silver_collection"]].find_one(
                {"activities.NaceLabel": {"$exists": True, "$ne": None}},
                {"_id": 0},
            )
            result.ok(labeled is not None and labeled_nace is not None, "Labels FR (StatusLabel + NaceLabel)")
        else:
            result.ok(labeled is not None, "Labels FR (StatusLabel; activity.csv absent)")

        state_col = db[cfg["mongodb"]["state_collection"]]
        hotellerie_pending = state_col.count_documents(
            {"source": "nbb", "artifact_id": "hotellerie", "status": "pending"}
        )
        has_activity = (Path(cfg["kbo"]["source_dir"]) / "activity.csv").exists()
        if has_activity:
            result.ok(hotellerie_pending > 0, f"Hôtellerie StateDB pending: {hotellerie_pending}")
        else:
            result.ok(
                True,
                "Hôtellerie: activity.csv absent — filtre NACE indisponible",
                warn=True,
            )

        nbb_done = state_col.count_documents(
            {"source": "nbb", "artifact_id": "hotellerie", "status": "done"}
        )
        nbb_csvs = list((Path(cfg["bronze"]["base_path"]) / "nbb" / "csvs").rglob("*.csv"))
        nbb_ok = nbb_done > 0 or len(nbb_csvs) > 0
        if nbb_ok:
            result.ok(True, f"NBB: done={nbb_done}, csvs={len(nbb_csvs)}")
        else:
            result.ok(True, "NBB en attente cluster (403 probable en local)", warn=True)

    except Exception as exc:
        result.ok(False, f"MongoDB Silver: {exc}")

    return result


def verify_day3(cfg: dict, api_base: str = "http://localhost:8000") -> CheckResult:
    result = CheckResult()
    passed, out = _run_script("test_gold_pipeline.py")
    result.ok(passed, "test_gold_pipeline.py 3/3")

    try:
        db = _mongo_db(cfg)
        gold_col = db[cfg["gold"]["collection"]]
        silver_col = db[cfg["mongodb"]["silver_collection"]]
        gold_count = gold_col.count_documents({})
        result.ok(gold_count >= 1, f"hotel_gold: {gold_count} document(s)")
        sample_bce = None
        for g in gold_col.find({}, {"enterprise_number": 1}):
            bce = g.get("enterprise_number")
            dotted = f"{bce[:4]}.{bce[4:7]}.{bce[7:]}" if bce and len(bce) == 10 else bce
            if silver_col.find_one({"EnterpriseNumber": {"$in": [bce, dotted]}}):
                sample_bce = bce
                break
    except Exception as exc:
        result.ok(False, f"MongoDB Gold: {exc}")
        sample_bce = None

    try:
        r = requests.get(f"{api_base}/api/health", timeout=5)
        result.ok(r.status_code == 200, f"API /api/health: {r.status_code}")
    except Exception as exc:
        result.ok(False, f"API health: {exc} (lancer uvicorn)")

    try:
        r = requests.get(f"{api_base}/api/search?q=hotel", timeout=5)
        if r.status_code == 200:
            data = r.json()
            result.ok(len(data) > 0, f"API search: {len(data)} resultat(s)")
        else:
            result.ok(False, f"API search: HTTP {r.status_code}")
    except Exception as exc:
        result.ok(False, f"API search: {exc}")

    if sample_bce:
        try:
            r = requests.get(f"{api_base}/api/enterprises/{sample_bce}", timeout=5)
            if r.status_code == 200:
                gold = r.json().get("gold") or {}
                years = gold.get("years") or []
                result.ok(len(years) > 0, f"API fiche {sample_bce}: {len(years)} exercice(s)")
            else:
                result.ok(False, f"API fiche: HTTP {r.status_code}")
        except Exception as exc:
            result.ok(False, f"API fiche: {exc}")

    frontend = ROOT.parent / "frontend"
    if (frontend / "package.json").exists():
        proc = subprocess.run(
            ["npm", "run", "build"],
            cwd=str(frontend),
            capture_output=True,
            text=True,
        )
        result.ok(proc.returncode == 0, "frontend npm run build")
        if proc.returncode != 0:
            for line in (proc.stdout + proc.stderr).strip().splitlines()[-5:]:
                print(f"    {line}")
    else:
        result.ok(False, "frontend/package.json introuvable")

    return result


def print_day_result(day: int, result: CheckResult, subtitle: str) -> bool:
    print()
    if result.warnings:
        for w in result.warnings:
            print(f"  Note: {w}")
    if result.passed():
        print(BANNER)
        print(f"  OK JOUR {day} — {subtitle}")
        print(BANNER)
        return True
    print(BANNER)
    print(f"  ECHEC JOUR {day}")
    print(BANNER)
    for f in result.failures:
        print(f"  -> {f}")
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Verification jour par jour BelReg")
    parser.add_argument("--day", choices=["1", "2", "3", "all"], default="all")
    parser.add_argument("--api-base", default="http://localhost:8000")
    parser.add_argument("--demo-min", type=int, default=DEMO_MIN_ENTERPRISES)
    args = parser.parse_args()

    cfg = load_config()
    days = [1, 2, 3] if args.day == "all" else [int(args.day)]

    subtitles = {
        1: "Bronze operationnel",
        2: "Silver + hotellerie (+ NBB si reseau)",
        3: "Gold + API + Frontend",
    }
    verifiers = {
        1: lambda: verify_day1(cfg, args.demo_min),
        2: lambda: verify_day2(cfg),
        3: lambda: verify_day3(cfg, args.api_base),
    }

    for day in days:
        print(f"\n### Verification JOUR {day} ###")
        result = verifiers[day]()
        if not print_day_result(day, result, subtitles[day]):
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
