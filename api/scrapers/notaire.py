"""Scraper statuts notaire.be — asyncio + rotation Tor."""
from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncIterator

import aiohttp
from aiohttp_socks import ProxyConnector

DEFAULT_PROXIES = [
    "socks5h://localhost:9050",
    "socks5h://localhost:9052",
    "socks5h://localhost:9054",
]


def _bce_for_url(bce: str) -> str:
    b = bce.replace(".", "")
    if len(b) == 10:
        return f"{b[:4]}.{b[4:7]}.{b[7:]}"
    return bce


async def _fetch_json(
    session: aiohttp.ClientSession,
    url: str,
    proxy: str | None,
) -> tuple[int, Any]:
    try:
        async with session.get(url, proxy=proxy, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            if resp.status == 200:
                return resp.status, await resp.json(content_type=None)
            return resp.status, None
    except Exception:
        return 0, None


async def stream_statuts(
    bce: str,
    proxies: list[str] | None = None,
) -> AsyncIterator[dict[str, Any]]:
    """Async generator — yield chaque document statutaire."""
    proxy_list = proxies or DEFAULT_PROXIES
    bce_url = _bce_for_url(bce)
    base_url = f"https://statuts.notaire.be/stapor_v1/enterprise/{bce_url}/statutes"

    for proxy in proxy_list:
        connector = ProxyConnector.from_url(proxy) if proxy else None
        async with aiohttp.ClientSession(connector=connector) as session:
            status, data = await _fetch_json(session, base_url, None if connector else proxy)
            if status in (403, 429, 0):
                continue
            if not data:
                continue

            items = data if isinstance(data, list) else data.get("statutes", data.get("content", []))
            if isinstance(items, dict):
                items = [items]

            for item in items or []:
                doc = _normalize_statut(item, bce)
                if doc:
                    yield doc
            return

    yield {
        "document_id": "error",
        "title": "Scraping échoué — tous les proxies ont échoué",
        "type": "error",
        "enterprise_number": bce.replace(".", ""),
    }


def _normalize_statut(item: dict, bce: str) -> dict[str, Any]:
    doc_id = (
        item.get("id")
        or item.get("reference")
        or item.get("documentId")
        or item.get("actNumber")
        or str(hash(json.dumps(item, sort_keys=True, default=str)))
    )
    return {
        "document_id": str(doc_id),
        "title": item.get("title") or item.get("name") or item.get("actType") or "Statut",
        "date": item.get("date") or item.get("depositDate") or item.get("publicationDate"),
        "url": item.get("url") or item.get("documentUrl"),
        "type": item.get("type") or item.get("actType") or "statut",
        "enterprise_number": bce.replace(".", ""),
        "raw": item,
    }


async def collect_statuts(bce: str, proxies: list[str] | None = None) -> list[dict]:
    results = []
    async for doc in stream_statuts(bce, proxies):
        if doc.get("type") != "error":
            results.append(doc)
    return results
