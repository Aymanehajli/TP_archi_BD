"""Configuration API — lit config ingestion."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import yaml

_INGESTION_ROOT = Path(__file__).resolve().parents[1] / "ingestion"
if str(_INGESTION_ROOT) not in sys.path:
    sys.path.insert(0, str(_INGESTION_ROOT))

_CONFIG_PATH = _INGESTION_ROOT / "config" / "config.yaml"


def load_config() -> dict:
    cfg_path = Path(os.environ.get("BRONZE_CONFIG_PATH", _CONFIG_PATH))
    with open(cfg_path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if uri := os.environ.get("BRONZE_MONGODB_URI"):
        cfg["mongodb"]["uri"] = uri
    if proxies := os.environ.get("TOR_PROXIES"):
        cfg.setdefault("tor", {})["proxies"] = [p.strip() for p in proxies.split(",")]
    return cfg
