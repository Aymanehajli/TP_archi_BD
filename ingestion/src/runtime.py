"""Connexions runtime : MongoDB avec repli sur fichiers JSON locaux."""
from __future__ import annotations

from pathlib import Path

from src.db.file_enterprises import FileEnterpriseRepository
from src.db.file_state import FileStateDB
from src.db.mongodb import EnterpriseDocumentRepository, EnterpriseRepository, MongoClientFactory, StateDB


def get_stores(cfg: dict, on_warn=None):
    """Retourne (state_db, enterprise_repo, backend) — mongodb ou file."""
    try:
        factory = MongoClientFactory(cfg["mongodb"]["uri"], cfg["mongodb"]["database"])
        factory.client.admin.command("ping")
        db = factory.db
        return (
            StateDB(db[cfg["mongodb"]["state_collection"]]),
            EnterpriseRepository(db[cfg["mongodb"]["enterprises_collection"]]),
            "mongodb",
        )
    except Exception:
        if on_warn:
            on_warn("[WARN] MongoDB indisponible — repli sur fichiers locaux")
        base = Path(cfg["bronze"]["base_path"])
        return (
            FileStateDB(base / "_meta" / "ingestion_state.json"),
            FileEnterpriseRepository(base / "_meta" / "enterprises.json"),
            "file",
        )


def require_mongo_db(cfg: dict, on_warn=None):
    """Exige une connexion MongoDB active (couche Silver)."""
    try:
        factory = MongoClientFactory(cfg["mongodb"]["uri"], cfg["mongodb"]["database"])
        factory.client.admin.command("ping")
        return factory.db
    except Exception as exc:
        if on_warn:
            on_warn(f"[WARN] MongoDB requis : {exc}")
        raise


def get_silver_repos(cfg: dict, db):
    """Retourne (finale_repo, silver_repo, state_db) pour le pipeline Silver."""
    return (
        EnterpriseDocumentRepository(db[cfg["mongodb"]["finale_collection"]]),
        EnterpriseDocumentRepository(db[cfg["mongodb"]["silver_collection"]]),
        StateDB(db[cfg["mongodb"]["state_collection"]]),
    )


def get_gold_repos(cfg: dict, db):
    """Retourne (gold_repo, state_db) pour le pipeline Gold."""
    from src.db.mongodb import GoldRepository

    return (
        GoldRepository(db[cfg["gold"]["collection"]]),
        StateDB(db[cfg["mongodb"]["state_collection"]]),
    )


def get_api_repos(cfg: dict, db):
    """Repositories pour l'API FastAPI."""
    from src.db.mongodb import DirigeantsRepository, GoldRepository, StatutsRepository

    return {
        "silver": EnterpriseDocumentRepository(db[cfg["mongodb"]["silver_collection"]]),
        "gold": GoldRepository(db[cfg["gold"]["collection"]]),
        "statuts": StatutsRepository(db[cfg["statuts"]["collection"]]),
        "dirigeants": DirigeantsRepository(db[cfg["dirigeants"]["collection"]]),
        "state": StateDB(db[cfg["mongodb"]["state_collection"]]),
    }
