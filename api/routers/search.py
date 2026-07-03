"""Recherche entreprise par nom ou BCE."""
from __future__ import annotations

import re

from fastapi import APIRouter, Query

from api.dependencies import format_bce_dotted, get_repos, normalize_bce
from api.models.schemas import SearchResult

router = APIRouter(prefix="/search", tags=["search"])


def _primary_name(doc: dict) -> str | None:
    for d in doc.get("denominations", []):
        if d.get("TypeOfDenomination") == "1":
            return d.get("Denomination")
    denominations = doc.get("denominations", [])
    return denominations[0].get("Denomination") if denominations else None


@router.get("", response_model=list[SearchResult])
def search_enterprises(q: str = Query(..., min_length=1)):
    repos = get_repos()
    silver = repos["silver"]
    q_clean = q.strip()
    bce_query = normalize_bce(q_clean.replace(" ", ""))

    if re.fullmatch(r"\d{10}", bce_query):
        dotted = format_bce_dotted(bce_query)
        docs = list(
            silver.col.find(
                {"$or": [{"EnterpriseNumber": dotted}, {"EnterpriseNumber": bce_query}]},
                {"_id": 0},
            ).limit(20)
        )
    else:
        pattern = re.escape(q_clean)
        docs = list(
            silver.col.find(
                {"denominations.Denomination": {"$regex": pattern, "$options": "i"}},
                {"_id": 0},
            ).limit(20)
        )

    results = []
    for doc in docs:
        en = doc.get("EnterpriseNumber", "")
        results.append(
            SearchResult(
                enterprise_number=normalize_bce(en),
                name=_primary_name(doc),
                status=doc.get("Status"),
                juridical_form_label=doc.get("JuridicalFormLabel"),
            )
        )
    return results
