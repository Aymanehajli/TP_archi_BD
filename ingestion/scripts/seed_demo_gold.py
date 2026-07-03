#!/usr/bin/env python3
"""Seed démo — données Gold synthétiques pour tests frontend."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.config import load_config
from src.gold_ratios import build_year_entry, consolidate_gold_document
from src.runtime import get_gold_repos, get_silver_repos, require_mongo_db


def _default_bce_from_silver(cfg: dict, db) -> str:
    _, silver_repo, _ = get_silver_repos(cfg, db)
    doc = silver_repo.col.find_one({}, {"EnterpriseNumber": 1})
    if not doc:
        return "0878065378"
    return str(doc["EnterpriseNumber"]).replace(".", "")


def seed_demo_gold(bce: str | None = None) -> None:
    cfg = load_config()
    db = require_mongo_db(cfg)
    gold_repo, _ = get_gold_repos(cfg, db)
    bce = bce or _default_bce_from_silver(cfg, db)

    entries = []
    for year, ca in [(2022, 800_000), (2023, 950_000), (2024, 1_100_000)]:
        fields = {
            "chiffre_affaires": ca,
            "achats": ca * 0.4,
            "variation_stocks": ca * 0.02,
            "ebit": ca * 0.12,
            "resultat_net": ca * 0.08,
            "tresorerie": ca * 0.15,
            "dettes_financieres": ca * 0.1,
            "fonds_propres": ca * 0.35,
            "capital_souscrit": ca * 0.1,
        }
        entries.append(build_year_entry(fields, year=year, schema_type="full"))

    doc = consolidate_gold_document(bce, entries)
    gold_repo.upsert(doc)
    print(f"Gold démo inséré pour {bce}: {len(entries)} exercices")


if __name__ == "__main__":
    bce_arg = sys.argv[1] if len(sys.argv) > 1 else None
    seed_demo_gold(bce_arg)
