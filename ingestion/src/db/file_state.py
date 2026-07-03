"""State DB en JSON — repli local lorsque MongoDB n'est pas disponible."""
from __future__ import annotations

import json
from pathlib import Path

from src.db.mongodb import ArtifactStatus, IngestionState, StateDB


class FileStateDB(StateDB):
    """Interface identique à StateDB, persistance dans un fichier JSON."""

    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._cache: dict[str, dict] = {}
        if self.path.exists():
            self._cache = json.loads(self.path.read_text(encoding="utf-8"))

    @property
    def col(self):
        raise NotImplementedError("FileStateDB n'expose pas col")

    def _save(self) -> None:
        self.path.write_text(json.dumps(self._cache, indent=2, default=str), encoding="utf-8")

    def get(self, state: IngestionState) -> dict | None:
        return self._cache.get(state.state_key)

    def is_done(self, state: IngestionState) -> bool:
        doc = self.get(state)
        return doc is not None and doc.get("status") == ArtifactStatus.DONE.value

    def upsert(self, state: IngestionState) -> None:
        self._cache[state.state_key] = state.to_doc()
        self._save()

    def list_pending(self, source: str, limit: int = 100) -> list[dict]:
        return [d for d in self._cache.values() if d.get("source") == source and d.get("status") == "pending"][:limit]

    def list_done_enterprises(self, source: str = "nbb", limit: int | None = None) -> list[str]:
        results = [
            str(d["bce_number"]).replace(".", "")
            for d in self._cache.values()
            if d.get("source") == source
            and d.get("artifact_type") == "enterprise"
            and d.get("artifact_id") == "hotellerie"
            and d.get("status") == "done"
            and d.get("bce_number")
        ]
        return results[:limit] if limit else results

    def get_enterprise_state(self, bce: str) -> dict | None:
        key = self._enterprise_state_key(bce)
        return self._cache.get(key)

    def get_filings_done(self, bce: str) -> list[dict]:
        doc = self.get_enterprise_state(bce)
        if not doc:
            return []
        return list(doc.get("metadata", {}).get("filings_done", []))

    def append_filing_done(self, bce: str, filing: dict) -> None:
        from datetime import datetime, timezone

        from src.db.mongodb import IngestionState, ArtifactStatus

        bce_clean = bce.replace(".", "")
        key = self._enterprise_state_key(bce_clean)
        existing = self._cache.get(key, {})
        filings = list(existing.get("metadata", {}).get("filings_done", []))
        ref = filing.get("ref")
        if not any(f.get("ref") == ref for f in filings):
            filings.append(filing)
        existing.setdefault("metadata", {})["filings_done"] = filings
        existing["_id"] = key
        existing["bce_number"] = bce_clean
        existing["source"] = "nbb"
        existing["artifact_type"] = "enterprise"
        existing["artifact_id"] = "hotellerie"
        existing["status"] = existing.get("status", "done")
        existing["updated_at"] = datetime.now(timezone.utc).isoformat()
        self._cache[key] = existing
        self._save()

    def mark_gold_processed(self, bce: str) -> None:
        from datetime import datetime, timezone

        doc = self.get_enterprise_state(bce)
        if not doc:
            return
        doc.setdefault("metadata", {})["gold_processed_at"] = datetime.now(timezone.utc).isoformat()
        self._cache[doc["_id"]] = doc
        self._save()

    def list_enterprises_needing_gold(self, gold_col) -> list[str]:
        return self.list_done_enterprises()
