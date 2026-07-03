"""Utilitaires HDFS — upload et chemins {bce}/hbb/."""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path


def hbb_hdfs_path(hdfs_base: str, bce_nodot: str, filing_ref: str) -> str:
    """Chemin HDFS sujet : /{bce}/hbb/{filing_ref}.csv"""
    return f"{hdfs_base.rstrip('/')}/{bce_nodot}/hbb/{filing_ref}.csv"


def hbb_local_mirror(hdfs_base: str, bce_nodot: str, filing_ref: str, local_root: Path) -> Path:
    """Miroir local du chemin HDFS (fallback dev sans cluster)."""
    rel = f"{bce_nodot}/hbb/{filing_ref}.csv"
    return local_root / rel.lstrip("/")


def upload_to_hdfs(
    local_file: Path,
    hdfs_dest: str,
    namenode: str,
    use_local_fallback: bool = True,
    local_mirror_root: Path | None = None,
) -> str:
    """Upload vers HDFS via hdfs dfs -put, ou copie locale si fallback."""
    if use_local_fallback or not _hdfs_available(namenode):
        if local_mirror_root is None:
            raise ValueError("local_mirror_root requis en mode fallback")
        dest = local_mirror_root / hdfs_dest.lstrip("/")
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(local_file, dest)
        return hdfs_dest

    full_uri = f"{namenode.rstrip('/')}{hdfs_dest}"
    subprocess.run(
        ["hdfs", "dfs", "-mkdir", "-p", os.path.dirname(full_uri)],
        check=False,
        capture_output=True,
    )
    subprocess.run(["hdfs", "dfs", "-put", "-f", str(local_file), full_uri], check=True)
    return hdfs_dest


def _hdfs_available(namenode: str) -> bool:
    if os.environ.get("BRONZE_HDFS_FORCE_LOCAL", "").lower() in ("1", "true", "yes"):
        return False
    try:
        result = subprocess.run(
            ["hdfs", "dfs", "-ls", namenode],
            capture_output=True,
            timeout=5,
        )
        return result.returncode == 0
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False
