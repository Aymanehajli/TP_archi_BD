"""Scraper dirigeants kbopub.economie.fgov.be."""
from __future__ import annotations

import re
from typing import Any

import aiohttp
from bs4 import BeautifulSoup

KBOPUB_URL = "https://kbopub.economie.fgov.be/kbopub/zoeknummerform.html"


def _bce_dotted(bce: str) -> str:
    b = bce.replace(".", "")
    if len(b) == 10:
        return f"{b[:4]}.{b[4:7]}.{b[7:]}"
    return bce


async def scrape_dirigeants(bce: str) -> list[dict[str, Any]]:
    """Scrape les dirigeants depuis kbopub."""
    bce_dotted = _bce_dotted(bce)
    search_url = (
        "https://kbopub.economie.fgov.be/kbopub/zoeknummerform.html"
        f"?nummer={bce_dotted.replace('.', '')}&actionLu=Zoek"
    )

    headers = {"User-Agent": "BelReg-API/1.0"}
    async with aiohttp.ClientSession(headers=headers) as session:
        async with session.get(search_url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status != 200:
                return []
            html = await resp.text()

    return _parse_dirigeants_html(html)


def _parse_dirigeants_html(html: str) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "lxml")
    dirigeants: list[dict[str, Any]] = []

    for table in soup.find_all("table"):
        headers = [th.get_text(strip=True).lower() for th in table.find_all("th")]
        if not any(k in " ".join(headers) for k in ("fonction", "bestuurder", "gérant", "administrateur")):
            continue
        for row in table.find_all("tr"):
            cells = [td.get_text(" ", strip=True) for td in row.find_all("td")]
            if len(cells) < 2:
                continue
            name = cells[0]
            role = cells[1] if len(cells) > 1 else None
            if name and not re.match(r"^\d", name):
                dirigeants.append({
                    "name": name,
                    "role": role,
                    "start_date": cells[2] if len(cells) > 2 else None,
                    "end_date": cells[3] if len(cells) > 3 else None,
                })

    if not dirigeants:
        for heading in soup.find_all(["h2", "h3", "strong"]):
            text = heading.get_text(strip=True).lower()
            if "bestuurder" in text or "gérant" in text or "administrateur" in text:
                sibling = heading.find_next("table") or heading.find_next("ul")
                if sibling:
                    for li in sibling.find_all("li"):
                        parts = li.get_text(" ", strip=True).split(" - ", 1)
                        dirigeants.append({
                            "name": parts[0],
                            "role": parts[1] if len(parts) > 1 else text,
                        })

    seen = set()
    unique = []
    for d in dirigeants:
        key = (d.get("name"), d.get("role"))
        if key not in seen:
            seen.add(key)
            unique.append(d)
    return unique
