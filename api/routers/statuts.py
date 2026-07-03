"""Endpoint SSE — statuts notaire."""
from __future__ import annotations

import json

from fastapi import APIRouter
from fastapi.responses import StreamingResponse

from api.config import load_config
from api.dependencies import get_repos, normalize_bce
from api.scrapers.notaire import stream_statuts

router = APIRouter(prefix="/enterprises", tags=["statuts"])


@router.get("/{bce}/statuts")
async def stream_enterprise_statuts(bce: str):
    repos = get_repos()
    bce_norm = normalize_bce(bce)
    cfg = load_config()
    proxies = cfg.get("tor", {}).get("proxies", [])

    if repos["statuts"].has_data(bce_norm):
        cached = repos["statuts"].get_all(bce_norm)

        async def cached_stream():
            for doc in cached:
                yield f"event: document\ndata: {json.dumps(doc, default=str)}\n\n"
            yield f"event: done\ndata: {json.dumps({'cached': True})}\n\n"

        return StreamingResponse(cached_stream(), media_type="text/event-stream")

    async def event_stream():
        async for doc in stream_statuts(bce_norm, proxies):
            if doc.get("type") == "error":
                yield f"event: error\ndata: {json.dumps(doc, default=str)}\n\n"
                continue
            repos["statuts"].upsert_document(bce_norm, doc)
            yield f"event: document\ndata: {json.dumps(doc, default=str)}\n\n"
        yield f"event: done\ndata: {json.dumps({'cached': False})}\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")
