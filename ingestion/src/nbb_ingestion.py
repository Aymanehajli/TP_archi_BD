"""Téléchargements NBB, eJustice et Statuts notaire."""
from __future__ import annotations

from pathlib import Path
from typing import Callable

import requests

from src.db.mongodb import ArtifactStatus, IngestionState, StateDB
from src.hdfs_utils import hbb_hdfs_path, hbb_local_mirror, upload_to_hdfs
from src.kbo_ingestion import hdfs_path


def _hdfs_cfg(cfg: dict) -> tuple[str, str, bool, Path]:
    hdfs = cfg.get("hdfs", {})
    namenode = hdfs.get("namenode", "hdfs://namenode:8020")
    base_path = hdfs.get("base_path", "/data")
    use_fallback = hdfs.get("use_local_fallback", True)
    mirror_root = Path(cfg["bronze"]["base_path"]) / "_hdfs_mirror"
    return namenode, base_path, use_fallback, mirror_root


def _upload_csv_to_hbb(
    local_csv: Path,
    bce_nodot: str,
    filing_ref: str,
    year: int,
    cfg: dict,
    state_db: StateDB,
) -> str:
    """Copie le CSV vers HDFS {bce}/hbb/{ref}.csv et met à jour filings_done."""
    namenode, hdfs_base, use_fallback, mirror_root = _hdfs_cfg(cfg)
    hpath = hbb_hdfs_path(hdfs_base, bce_nodot, filing_ref)
    upload_to_hdfs(
        local_csv,
        hpath,
        namenode,
        use_local_fallback=use_fallback,
        local_mirror_root=mirror_root,
    )
    state_db.append_filing_done(
        bce_nodot,
        {"year": year, "ref": str(filing_ref), "hdfs_path": hpath},
    )
    return hpath


def download_nbb_deposit(
    bce_nodot: str,
    deposit: dict,
    bronze_dir: Path,
    hdfs_prefix: str,
    state_db: StateDB,
    cfg: dict | None = None,
) -> bool:
    """Télécharge un dépôt NBB (PDF + CSV) si absent de la State DB."""
    ref = deposit.get("referenceNumber") or deposit.get("id")
    year = deposit.get("exerciseYear") or deposit.get("fiscalYear")
    if not ref or not year:
        return False

    csv_local_path: Path | None = None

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
            if artifact_type == "csv_nbb":
                existing = state_db.get(state)
                if existing and existing.get("local_path"):
                    csv_local_path = Path(existing["local_path"])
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
            if artifact_type == "csv_nbb":
                csv_local_path = dest
        except Exception as e:
            state_db.mark_error(state, str(e))
            return False

    if csv_local_path and cfg:
        try:
            _upload_csv_to_hbb(csv_local_path, bce_nodot, str(ref), int(year), cfg, state_db)
        except Exception:
            pass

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
                download_nbb_deposit(bce, deposit, bronze_dir, hdfs_prefix, state_db, cfg=cfg)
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
