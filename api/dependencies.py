"""Dépendances FastAPI — connexions MongoDB."""
from __future__ import annotations

from functools import lru_cache

from api.config import load_config


@lru_cache
def get_repos() -> dict:
    from src.runtime import get_api_repos, require_mongo_db

    cfg = load_config()
    db = require_mongo_db(cfg)
    return get_api_repos(cfg, db)


def normalize_bce(bce: str) -> str:
    return bce.replace(".", "").strip()


def format_bce_dotted(bce: str) -> str:
    b = normalize_bce(bce)
    if len(b) == 10:
        return f"{b[:4]}.{b[4:7]}.{b[7:]}"
    return bce
