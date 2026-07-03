"""Endpoint dirigeants kbopub."""
from __future__ import annotations

from fastapi import APIRouter

from api.dependencies import get_repos, normalize_bce
from api.models.schemas import Dirigeant, DirigeantsResponse
from api.scrapers.kbopub import scrape_dirigeants

router = APIRouter(prefix="/enterprises", tags=["dirigeants"])


@router.get("/{bce}/dirigeants", response_model=DirigeantsResponse)
async def get_dirigeants(bce: str):
    repos = get_repos()
    bce_norm = normalize_bce(bce)

    cached = repos["dirigeants"].get(bce_norm)
    if cached and cached.get("dirigeants"):
        return DirigeantsResponse(
            enterprise_number=bce_norm,
            dirigeants=[Dirigeant(**d) for d in cached["dirigeants"]],
            cached=True,
        )

    raw = await scrape_dirigeants(bce_norm)
    repos["dirigeants"].upsert(bce_norm, {"dirigeants": raw})

    return DirigeantsResponse(
        enterprise_number=bce_norm,
        dirigeants=[Dirigeant(**d) for d in raw],
        cached=False,
    )
