"""MongoDB — catalogue entreprises et State DB (suivi d'ingestion)."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Iterator

from pymongo import ASCENDING, MongoClient, UpdateOne
from pymongo.collection import Collection
from pymongo.database import Database


class ArtifactStatus(str, Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    DONE = "done"
    ERROR = "error"


@dataclass
class IngestionState:
    """Représente un artefact ingéré ou en attente de traitement."""

    source: str
    bce_number: str | None
    artifact_type: str
    artifact_id: str
    year: int | None = None
    status: ArtifactStatus = ArtifactStatus.PENDING
    hdfs_path: str | None = None
    local_path: str | None = None
    snapshot_id: str | None = None
    error_message: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def state_key(self) -> str:
        parts = [self.source, self.artifact_type, self.artifact_id]
        if self.bce_number:
            parts.append(self.bce_number.replace(".", ""))
        if self.year is not None:
            parts.append(str(self.year))
        if self.snapshot_id:
            parts.append(self.snapshot_id)
        return "|".join(parts)

    def to_doc(self) -> dict:
        d = asdict(self)
        d["_id"] = self.state_key
        d["status"] = self.status.value
        return d


class MongoClientFactory:
    def __init__(self, uri: str, database: str):
        self.uri = uri
        self.database_name = database
        self._client: MongoClient | None = None

    @property
    def client(self) -> MongoClient:
        if self._client is None:
            self._client = MongoClient(self.uri, serverSelectionTimeoutMS=3000)
        return self._client

    @property
    def db(self) -> Database:
        return self.client[self.database_name]


class StateDB:
    """Suivi des artefacts ingérés — évite les re-traitements inutiles."""

    def __init__(self, collection: Collection):
        self.col = collection
        self._ensure_indexes()

    def _ensure_indexes(self) -> None:
        self.col.create_index([("source", ASCENDING), ("status", ASCENDING)])
        self.col.create_index([("bce_number", ASCENDING), ("year", ASCENDING)])
        self.col.create_index("updated_at")

    def get(self, state: IngestionState) -> dict | None:
        return self.col.find_one({"_id": state.state_key})

    def is_done(self, state: IngestionState) -> bool:
        doc = self.get(state)
        return doc is not None and doc.get("status") == ArtifactStatus.DONE.value

    def upsert(self, state: IngestionState) -> None:
        doc = state.to_doc()
        self.col.replace_one({"_id": doc["_id"]}, doc, upsert=True)

    def mark_done(
        self,
        state: IngestionState,
        hdfs_path: str | None = None,
        local_path: str | None = None,
        **metadata,
    ) -> None:
        state.status = ArtifactStatus.DONE
        state.hdfs_path = hdfs_path
        state.local_path = local_path
        state.error_message = None
        state.metadata.update(metadata)
        state.updated_at = datetime.now(timezone.utc)
        self.upsert(state)

    def mark_error(self, state: IngestionState, error: str) -> None:
        state.status = ArtifactStatus.ERROR
        state.error_message = error
        state.updated_at = datetime.now(timezone.utc)
        self.upsert(state)

    def list_pending(self, source: str, limit: int = 100) -> list[dict]:
        return list(
            self.col.find({"source": source, "status": ArtifactStatus.PENDING.value}).limit(limit)
        )

    def snapshot_ingested(self, source: str, snapshot_id: str, artifact_id: str) -> bool:
        probe = IngestionState(
            source=source,
            bce_number=None,
            artifact_type="full_snapshot",
            artifact_id=artifact_id,
            snapshot_id=snapshot_id,
            status=ArtifactStatus.DONE,
        )
        return self.is_done(probe)

    def _enterprise_state_key(self, bce: str) -> str:
        bce_clean = bce.replace(".", "")
        return f"nbb|enterprise|hotellerie|{bce_clean}"

    def get_enterprise_state(self, bce: str) -> dict | None:
        return self.col.find_one({"_id": self._enterprise_state_key(bce)})

    def list_done_enterprises(self, source: str = "nbb", limit: int | None = None) -> list[str]:
        query = {
            "source": source,
            "artifact_type": "enterprise",
            "artifact_id": "hotellerie",
            "status": ArtifactStatus.DONE.value,
        }
        cursor = self.col.find(query, {"bce_number": 1})
        if limit:
            cursor = cursor.limit(limit)
        return [str(d["bce_number"]).replace(".", "") for d in cursor if d.get("bce_number")]

    def get_filings_done(self, bce: str) -> list[dict]:
        doc = self.get_enterprise_state(bce)
        if not doc:
            return []
        return list(doc.get("metadata", {}).get("filings_done", []))

    def append_filing_done(self, bce: str, filing: dict) -> None:
        bce_clean = bce.replace(".", "")
        state = IngestionState(
            source="nbb",
            bce_number=bce_clean,
            artifact_type="enterprise",
            artifact_id="hotellerie",
        )
        existing = self.get(state) or state.to_doc()
        filings = list(existing.get("metadata", {}).get("filings_done", []))
        ref = filing.get("ref")
        if not any(f.get("ref") == ref for f in filings):
            filings.append(filing)
        state.status = ArtifactStatus(existing.get("status", ArtifactStatus.DONE.value))
        state.metadata = dict(existing.get("metadata", {}))
        state.metadata["filings_done"] = filings
        state.updated_at = datetime.now(timezone.utc)
        self.upsert(state)

    def mark_gold_processed(self, bce: str) -> None:
        doc = self.get_enterprise_state(bce)
        if not doc:
            return
        self.col.update_one(
            {"_id": doc["_id"]},
            {"$set": {"metadata.gold_processed_at": datetime.now(timezone.utc)}},
        )

    def list_enterprises_needing_gold(self, gold_col: Collection) -> list[str]:
        """Entreprises done dont filings_done > gold last_updated."""
        bces = self.list_done_enterprises()
        needing: list[str] = []
        for bce in bces:
            filings = self.get_filings_done(bce)
            if not filings:
                continue
            gold_doc = gold_col.find_one({"enterprise_number": bce})
            if not gold_doc:
                needing.append(bce)
                continue
            gold_at = gold_doc.get("last_updated")
            enterprise_doc = self.get_enterprise_state(bce)
            gold_processed = (enterprise_doc or {}).get("metadata", {}).get("gold_processed_at")
            if gold_processed and gold_at and gold_processed >= gold_at:
                filing_count = len(filings)
                year_count = len(gold_doc.get("years", []))
                if filing_count > year_count:
                    needing.append(bce)
            else:
                needing.append(bce)
        return needing


class GoldRepository:
    """Couche Gold — indicateurs financiers par entreprise."""

    def __init__(self, collection: Collection):
        self.col = collection
        self._ensure_indexes()

    def _ensure_indexes(self) -> None:
        self.col.create_index("enterprise_number", unique=True)
        self.col.create_index("last_updated")

    def get(self, enterprise_number: str) -> dict | None:
        bce = enterprise_number.replace(".", "")
        return self.col.find_one({"enterprise_number": bce}, {"_id": 0})

    def bulk_upsert(self, documents: list[dict]) -> int:
        if not documents:
            return 0
        ops = []
        for doc in documents:
            payload = {k: v for k, v in doc.items() if k != "created_at"}
            ops.append(
                UpdateOne(
                    {"enterprise_number": doc["enterprise_number"]},
                    {"$set": payload, "$setOnInsert": {"created_at": datetime.now(timezone.utc)}},
                    upsert=True,
                )
            )
        result = self.col.bulk_write(ops, ordered=False)
        return result.upserted_count + result.modified_count

    def upsert(self, document: dict) -> None:
        self.bulk_upsert([document])


class StatutsRepository:
    """Cache des statuts notariaux."""

    def __init__(self, collection: Collection):
        self.col = collection
        self._ensure_indexes()

    def _ensure_indexes(self) -> None:
        self.col.create_index("enterprise_number")
        self.col.create_index([("enterprise_number", ASCENDING), ("document_id", ASCENDING)], unique=True)

    def get_all(self, enterprise_number: str) -> list[dict]:
        bce = enterprise_number.replace(".", "")
        return list(self.col.find({"enterprise_number": bce}, {"_id": 0}))

    def has_data(self, enterprise_number: str) -> bool:
        bce = enterprise_number.replace(".", "")
        return self.col.count_documents({"enterprise_number": bce}) > 0

    def upsert_document(self, enterprise_number: str, document: dict) -> None:
        bce = enterprise_number.replace(".", "")
        doc_id = document.get("id") or document.get("document_id") or document.get("reference")
        self.col.update_one(
            {"enterprise_number": bce, "document_id": str(doc_id)},
            {"$set": {**document, "enterprise_number": bce, "document_id": str(doc_id)}},
            upsert=True,
        )


class DirigeantsRepository:
    """Cache des dirigeants kbopub."""

    def __init__(self, collection: Collection):
        self.col = collection
        self._ensure_indexes()

    def _ensure_indexes(self) -> None:
        self.col.create_index("enterprise_number", unique=True)

    def get(self, enterprise_number: str) -> dict | None:
        bce = enterprise_number.replace(".", "")
        return self.col.find_one({"enterprise_number": bce}, {"_id": 0})

    def has_data(self, enterprise_number: str) -> bool:
        return self.get(enterprise_number) is not None

    def upsert(self, enterprise_number: str, data: dict) -> None:
        bce = enterprise_number.replace(".", "")
        self.col.update_one(
            {"enterprise_number": bce},
            {"$set": {**data, "enterprise_number": bce, "updated_at": datetime.now(timezone.utc)}},
            upsert=True,
        )


class EnterpriseRepository:
    """Catalogue des entreprises belges indexées par numéro BCE."""

    def __init__(self, collection: Collection):
        self.col = collection
        self._ensure_indexes()

    def _ensure_indexes(self) -> None:
        self.col.create_index("bce_number", unique=True)
        self.col.create_index("status")
        self.col.create_index("juridical_form")

    def count(self) -> int:
        return self.col.count_documents({})

    def bulk_upsert(self, enterprises: list[dict]) -> int:
        if not enterprises:
            return 0
        ops = [
            UpdateOne(
                {"bce_number": e["bce_number"]},
                {"$set": e, "$setOnInsert": {"created_at": datetime.now(timezone.utc)}},
                upsert=True,
            )
            for e in enterprises
        ]
        result = self.col.bulk_write(ops, ordered=False)
        return result.upserted_count + result.modified_count

    def iter_bce_numbers(self, batch_size: int = 10_000, limit: int | None = None) -> Iterator[list[str]]:
        cursor = self.col.find({}, {"bce_number": 1, "_id": 0}).batch_size(batch_size)
        batch: list[str] = []
        n = 0
        for doc in cursor:
            batch.append(doc["bce_number"])
            n += 1
            if len(batch) >= batch_size:
                yield batch
                batch = []
            if limit and n >= limit:
                break
        if batch:
            yield batch

    def get_sample(self, n: int = 5) -> list[dict]:
        return list(self.col.find().limit(n))


class EnterpriseDocumentRepository:
    """Documents entreprise enrichis (enterprise_finale / enterprise_silver)."""

    def __init__(self, collection: Collection):
        self.col = collection
        self._ensure_indexes()

    def _ensure_indexes(self) -> None:
        self.col.create_index("EnterpriseNumber", unique=True)
        self.col.create_index("Status")
        self.col.create_index("JuridicalForm")

    def count(self) -> int:
        return self.col.count_documents({})

    def bulk_upsert(self, documents: list[dict]) -> int:
        if not documents:
            return 0
        ops = []
        for doc in documents:
            payload = {k: v for k, v in doc.items() if k != "created_at"}
            ops.append(
                UpdateOne(
                    {"EnterpriseNumber": doc["EnterpriseNumber"]},
                    {"$set": payload, "$setOnInsert": {"created_at": datetime.now(timezone.utc)}},
                    upsert=True,
                )
            )
        result = self.col.bulk_write(ops, ordered=False)
        return result.upserted_count + result.modified_count

    def iter_documents(
        self, batch_size: int = 5_000, limit: int | None = None
    ) -> Iterator[list[dict]]:
        cursor = self.col.find({}, {"_id": 0}).batch_size(batch_size)
        batch: list[dict] = []
        n = 0
        for doc in cursor:
            batch.append(doc)
            n += 1
            if len(batch) >= batch_size:
                yield batch
                batch = []
            if limit and n >= limit:
                break
        if batch:
            yield batch
