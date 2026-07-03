"""Conversion des dumps KBO Open Data vers la couche bronze (Parquet)."""
from __future__ import annotations

import csv
from pathlib import Path
from typing import Callable

import pandas as pd
import pyarrow.parquet as pq

from src.db.mongodb import ArtifactStatus, IngestionState, StateDB

KBO_TABLE_FILES = {
    "enterprise": "enterprise.csv",
    "denomination": "denomination.csv",
    "address": "address.csv",
    "activity": "activity.csv",
    "contact": "contact.csv",
    "establishment": "establishment.csv",
    "branch": "branch.csv",
    "code": "code.csv",
}


def read_kbo_meta(source_dir: Path) -> dict[str, str]:
    meta_path = source_dir / "meta.csv"
    if not meta_path.exists():
        return {}
    with open(meta_path, encoding="utf-8") as f:
        return {row["Variable"]: row["Value"] for row in csv.DictReader(f)}


def hdfs_path(hdfs_prefix: str, *parts: str) -> str:
    return "/".join([hdfs_prefix.rstrip("/"), *parts])


def _iter_kbo_csv_chunks(csv_path: Path, chunk_size: int):
    """Lit un CSV KBO via csv.reader (tolérant aux lignes tronquées en fin de fichier)."""
    skipped = 0
    with open(csv_path, encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        ncols = len(header)
        batch: list[list[str]] = []
        for row in reader:
            if len(row) != ncols:
                skipped += 1
                continue
            batch.append(row)
            if len(batch) >= chunk_size:
                yield pd.DataFrame(batch, columns=header), skipped
                batch = []
                skipped = 0
        if batch:
            yield pd.DataFrame(batch, columns=header), skipped


def _read_kbo_csv_full(csv_path: Path) -> pd.DataFrame:
    frames = []
    total_skipped = 0
    for chunk, skipped in _iter_kbo_csv_chunks(csv_path, chunk_size=500_000):
        total_skipped += skipped
        frames.append(chunk)
    if total_skipped:
        print(f"  [WARN] {csv_path.name}: {total_skipped} ligne(s) incomplete(s) ignoree(s)")
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def ingest_kbo_table_to_bronze(
    table: str,
    source_dir: Path,
    bronze_dir: Path,
    hdfs_prefix: str,
    snapshot_id: str,
    state_db: StateDB,
    chunk_size: int = 500_000,
    on_progress: Callable[[str], None] | None = None,
) -> str:
    """
    Transforme un CSV KBO en Parquet bronze partitionné par snapshot.
    S'appuie sur la State DB pour ignorer les extractions déjà traitées.
    """
    state = IngestionState(
        source="kbo",
        bce_number=None,
        artifact_type="full_snapshot",
        artifact_id=table,
        snapshot_id=snapshot_id,
    )
    if state_db.is_done(state):
        if on_progress:
            on_progress(f"  SKIP {table} (snapshot {snapshot_id} deja en State DB)")
        return state_db.get(state).get("local_path", "")

    csv_name = KBO_TABLE_FILES[table]
    csv_path = source_dir / csv_name
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)

    out_dir = bronze_dir / "kbo" / table / f"snapshot={snapshot_id}"
    parquet_files = list(out_dir.glob("*.parquet")) if out_dir.exists() else []
    if parquet_files and not state_db.is_done(state):
        total_rows = sum(pq.ParquetFile(p).metadata.num_rows for p in parquet_files)
        hpath = hdfs_path(hdfs_prefix, "kbo", table, f"snapshot={snapshot_id}")
        state_db.mark_done(
            state,
            hdfs_path=hpath,
            local_path=str(out_dir),
            rows=total_rows,
            format="parquet",
            backfilled=True,
        )
        if on_progress:
            on_progress(f"  SKIP {table} (bronze deja present, State DB mise a jour)")
        return str(out_dir)

    out_dir.mkdir(parents=True, exist_ok=True)
    state.status = ArtifactStatus.PENDING
    state_db.upsert(state)

    try:
        if table == "code":
            df = _read_kbo_csv_full(csv_path)
            part_path = out_dir / "part-00000.parquet"
            df.to_parquet(part_path, index=False)
            total_rows = len(df)
        else:
            total_rows = 0
            for i, (chunk, skipped) in enumerate(_iter_kbo_csv_chunks(csv_path, chunk_size)):
                if skipped and on_progress:
                    on_progress(f"    {table}: {skipped} ligne(s) incomplete(s) ignoree(s)")
                part_path = out_dir / f"part-{i:05d}.parquet"
                chunk.to_parquet(part_path, index=False)
                total_rows += len(chunk)
                if on_progress and i % 5 == 0:
                    on_progress(f"    {table}: {total_rows:,} lignes...")

        hpath = hdfs_path(hdfs_prefix, "kbo", table, f"snapshot={snapshot_id}")
        state_db.mark_done(
            state,
            hdfs_path=hpath,
            local_path=str(out_dir),
            rows=total_rows,
            format="parquet",
        )
        if on_progress:
            on_progress(f"  OK {table}: {total_rows:,} lignes -> {out_dir}")
        return str(out_dir)
    except Exception as e:
        state_db.mark_error(state, str(e))
        raise


def seed_enterprises_mongodb(
    source_dir: Path,
    enterprise_repo,
    batch_size: int = 10_000,
    demo_limit: int = 0,
    on_progress: Callable[[str], None] | None = None,
) -> int:
    """Alimente le catalogue entreprises depuis enterprise.csv."""
    csv_path = source_dir / "enterprise.csv"
    total = 0
    batch: list[dict] = []

    for chunk, _skipped in _iter_kbo_csv_chunks(csv_path, batch_size):
        for _, row in chunk.iterrows():
            if demo_limit and total + len(batch) >= demo_limit:
                break
            bce = row["EnterpriseNumber"]
            batch.append({
                "bce_number": bce,
                "bce_number_nodot": bce.replace(".", ""),
                "status": row.get("Status"),
                "juridical_situation": row.get("JuridicalSituation"),
                "type_of_enterprise": row.get("TypeOfEnterprise"),
                "juridical_form": row.get("JuridicalForm"),
                "start_date": row.get("StartDate"),
            })
            if len(batch) >= batch_size:
                enterprise_repo.bulk_upsert(batch)
                total += len(batch)
                batch = []
                if on_progress and total % 100_000 == 0:
                    on_progress(f"  MongoDB enterprises: {total:,}...")
        if demo_limit and total + len(batch) >= demo_limit:
            if demo_limit and total < demo_limit:
                batch = batch[: demo_limit - total]
            break
        if demo_limit and total >= demo_limit:
            break

    if batch:
        enterprise_repo.bulk_upsert(batch)
        total += len(batch)

    if on_progress:
        on_progress(f"  OK MongoDB: {total:,} entreprises indexees")
    return total
