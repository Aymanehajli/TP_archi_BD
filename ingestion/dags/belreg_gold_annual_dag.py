"""
DAG Airflow — recalcul annuel couche Gold (BelReg).

Étapes :
  1. Lister entreprises StateDB status=done
  2. Détecter nouveaux dépôts NBB
  3. Télécharger dépôts manquants
  4. Upload vers HDFS {bce}/hbb/
  5. Job Spark Gold
  6. Marquer gold_processed
"""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.config import load_config
from src.nbb_ingestion import download_nbb_deposit, fetch_nbb_deposits_api
from src.runtime import get_gold_repos, get_stores, require_mongo_db

default_args = {
    "owner": "belreg",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


def task_list_done_enterprises(**context):
    cfg = load_config()
    db = require_mongo_db(cfg)
    _, state_db = get_gold_repos(cfg, db)
    bces = state_db.list_done_enterprises()
    print(f"Entreprises done: {len(bces)}")
    context["ti"].xcom_push(key="bce_list", value=bces)
    return bces


def task_detect_new_filings(**context):
    cfg = load_config()
    db = require_mongo_db(cfg)
    _, state_db = get_gold_repos(cfg, db)
    bces = context["ti"].xcom_pull(key="bce_list", task_ids="list_done_enterprises") or []
    min_year = int(cfg.get("nbb", {}).get("min_year", 2021))
    needing_update = []

    for bce in bces:
        filings_done = {f.get("ref") for f in state_db.get_filings_done(bce)}
        deposits, status = fetch_nbb_deposits_api(bce)
        if status != 200:
            continue
        recent = [
            d for d in deposits
            if int(d.get("exerciseYear") or d.get("fiscalYear") or 0) >= min_year
        ]
        new_refs = [
            str(d.get("referenceNumber") or d.get("id"))
            for d in recent
            if str(d.get("referenceNumber") or d.get("id")) not in filings_done
        ]
        if new_refs:
            needing_update.append({"bce": bce, "new_count": len(new_refs)})

    print(f"Entreprises avec nouveaux dépôts: {len(needing_update)}")
    context["ti"].xcom_push(key="needing_update", value=needing_update)
    return needing_update


def task_download_missing(**context):
    cfg = load_config()
    db = require_mongo_db(cfg)
    state_db, _, _ = get_stores(cfg, on_warn=print)
    needing = context["ti"].xcom_pull(key="needing_update", task_ids="detect_new_filings") or []
    bronze_dir = Path(cfg["bronze"]["base_path"])
    hdfs_prefix = cfg["bronze"]["hdfs_prefix"]
    min_year = int(cfg.get("nbb", {}).get("min_year", 2021))
    downloaded = []

    for item in needing:
        bce = item["bce"]
        deposits, _ = fetch_nbb_deposits_api(bce)
        filings_done = {f.get("ref") for f in state_db.get_filings_done(bce)}
        for deposit in deposits:
            ref = str(deposit.get("referenceNumber") or deposit.get("id"))
            year = int(deposit.get("exerciseYear") or deposit.get("fiscalYear") or 0)
            if year < min_year or ref in filings_done:
                continue
            ok = download_nbb_deposit(bce, deposit, bronze_dir, hdfs_prefix, state_db, cfg=cfg)
            if ok:
                downloaded.append(bce)

    context["ti"].xcom_push(key="downloaded_bces", value=list(set(downloaded)))
    return downloaded


def task_spark_gold_job(**context):
    cfg = load_config()
    db = require_mongo_db(cfg)
    gold_repo, state_db = get_gold_repos(cfg, db)

    downloaded = context["ti"].xcom_pull(key="downloaded_bces", task_ids="download_missing") or []
    needing_gold = state_db.list_enterprises_needing_gold(gold_repo.col)
    bce_list = list(set(downloaded + needing_gold))

    if not bce_list:
        print("Aucune entreprise à recalculer")
        return 0

    job = ROOT / "spark" / "gold_ratios_job.py"
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        json.dump(bce_list, f)
        bce_file = f.name

    cmd = [sys.executable, str(job), "--bce-file", bce_file]
    print(f"Exécution: {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr)
        raise RuntimeError(f"Job Gold échoué: {result.stderr}")

    for bce in bce_list:
        state_db.mark_gold_processed(bce)

    return len(bce_list)


with DAG(
    dag_id="belreg_gold_annual",
    default_args=default_args,
    description="Recalcul annuel couche Gold — ratios financiers hôtellerie",
    schedule="@yearly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["belreg", "gold"],
) as dag:
    t1 = PythonOperator(task_id="list_done_enterprises", python_callable=task_list_done_enterprises)
    t2 = PythonOperator(task_id="detect_new_filings", python_callable=task_detect_new_filings)
    t3 = PythonOperator(task_id="download_missing", python_callable=task_download_missing)
    t4 = PythonOperator(task_id="spark_gold_job", python_callable=task_spark_gold_job)

    t1 >> t2 >> t3 >> t4
