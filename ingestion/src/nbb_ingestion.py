"""Téléchargements NBB, eJustice et Statuts notaire — module en cours d'extension."""
from __future__ import annotations

from pathlib import Path
from typing import Callable

import requests

from src.db.mongodb import ArtifactStatus, IngestionState, StateDB
from src.kbo_ingestion import hdfs_path


def download_nbb_deposit(
    bce_nodot: str,
    deposit: dict,
    bronze_dir: Path,
    hdfs_prefix: str,
    state_db: StateDB,
) -> bool:
    """Télécharge un dépôt NBB (PDF + CSV) si absent de la State DB."""
    ref = deposit.get("referenceNumber") or deposit.get("id")
    year = deposit.get("exerciseYear") or deposit.get("fiscalYear")
    if not ref or not year:
        return False

    for artifact_type, url_key, subdir, ext in [
        ("pdf", "pdfUrl", "pdfs", "pdf"),
        ("csv_nbb", "csvUrl", "csvs", "csv"),
    ]:
        url = deposit.get(url_key) or deposit.get("accountingDataUrl")
        if not url and artifact_type == "csv_nbb":
            continue
        state = IngestionState(
            source="nbb",
            bce_number=bce_nodot,
            artifact_type=artifact_type,
            artifact_id=str(ref),
            year=int(year),
        )
        if state_db.is_done(state):
            continue
        state.status = ArtifactStatus.PENDING
        state_db.upsert(state)
        try:
            dest_dir = bronze_dir / "nbb" / subdir / bce_nodot
            dest_dir.mkdir(parents=True, exist_ok=True)
            dest = dest_dir / f"{year}.{ext}"
            if url:
                r = requests.get(url, timeout=120, headers={"User-Agent": "BelReg-Bronze/1.0"})
                r.raise_for_status()
                dest.write_bytes(r.content)
            hpath = hdfs_path(hdfs_prefix, "nbb", subdir, bce_nodot, f"{year}.{ext}")
            state_db.mark_done(state, hdfs_path=hpath, local_path=str(dest))
        except Exception as e:
            state_db.mark_error(state, str(e))
            return False
    return True


def fetch_nbb_deposits_api(bce_nodot: str) -> tuple[list[dict], int]:
    """Interroge l'API publique NBB CBSO (peut renvoyer 403 hors réseau autorisé)."""
    url = f"https://consult.cbso.nbb.be/api/enterprise/{bce_nodot}/deposits"
    try:
        r = requests.get(
            url,
            params={"page": 0, "size": 50, "sort": "depositDate,desc"},
            headers={"Accept": "application/json", "User-Agent": "BelReg-Bronze/1.0"},
            timeout=30,
        )
        if r.status_code != 200:
            return [], r.status_code
        data = r.json()
        deposits = data.get("content", data) if isinstance(data, dict) else []
        return deposits, r.status_code
    except Exception:
        return [], 0


def scrape_hotellerie_pending(
    state_db: StateDB,
    bronze_dir: Path,
    hdfs_prefix: str,
    cfg: dict,
    limit: int = 50,
    on_progress: Callable[[str], None] | None = None,
) -> dict:
    """Scrape les dépôts NBB pour les entreprises hôtellerie en pending."""
    min_year = int(cfg.get("nbb", {}).get("min_year", 2021))
    pending_docs = list(
        state_db.col.find(
            {
                "source": "nbb",
                "status": ArtifactStatus.PENDING.value,
                "artifact_id": "hotellerie",
            }
        ).limit(limit)
    )

    stats = {
        "processed": 0,
        "done": 0,
        "errors": 0,
        "filings": 0,
        "rate_limited": 0,
        "forbidden": False,
    }

    for doc in pending_docs:
        stats["processed"] += 1
        bce = str(doc.get("bce_number", "")).replace(".", "")
        state = IngestionState(
            source="nbb",
            bce_number=bce,
            artifact_type="enterprise",
            artifact_id="hotellerie",
        )
        state.status = ArtifactStatus.IN_PROGRESS
        state_db.upsert(state)

        deposits, status_code = fetch_nbb_deposits_api(bce)
        if status_code == 403:
            stats["forbidden"] = True
            state.status = ArtifactStatus.PENDING
            state_db.upsert(state)
            if on_progress:
                on_progress(f"  NBB {bce}: API 403 (cluster requis)")
            break
        if status_code == 429:
            stats["rate_limited"] += 1
            state.status = ArtifactStatus.PENDING
            state_db.upsert(state)
            continue

        try:
            recent = [
                deposit
                for deposit in deposits
                if int(deposit.get("exerciseYear") or deposit.get("fiscalYear") or 0) >= min_year
            ]
            stats["filings"] += len(recent)
            for deposit in recent:
                download_nbb_deposit(bce, deposit, bronze_dir, hdfs_prefix, state_db)
            state_db.mark_done(state)
            stats["done"] += 1
            if on_progress:
                on_progress(f"  NBB {bce}: {len(recent)} depot(s) >= {min_year}")
        except Exception as exc:
            state_db.mark_error(state, str(exc))
            stats["errors"] += 1
            if on_progress:
                on_progress(f"  NBB {bce}: erreur — {exc}")

    return stats
