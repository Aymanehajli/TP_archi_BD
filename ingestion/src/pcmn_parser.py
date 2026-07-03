"""Parsing des CSV PCMN NBB (code_pcmn;valeur)."""
from __future__ import annotations

import csv
import io
import re
from pathlib import Path
from typing import Any


def _parse_amount(raw: str) -> float:
    cleaned = raw.strip().replace("\u00a0", "").replace(" ", "").replace(",", ".")
    if not cleaned:
        return 0.0
    try:
        return float(cleaned)
    except ValueError:
        return 0.0


def _normalize_code(code: str) -> str:
    return code.strip().lstrip("0") or "0"


def parse_pcmn_csv(content: str | bytes) -> dict[str, float]:
    """Parse un CSV PCMN et retourne {code_normalise: montant}."""
    if isinstance(content, bytes):
        content = content.decode("utf-8-sig", errors="replace")
    amounts: dict[str, float] = {}
    reader = csv.reader(io.StringIO(content), delimiter=";")
    for row in reader:
        if len(row) < 2:
            continue
        code_raw, value_raw = row[0], row[1]
        if code_raw.lower() in ("code_pcmn", "code", "pcmn"):
            continue
        code = _normalize_code(code_raw)
        amounts[code] = amounts.get(code, 0.0) + _parse_amount(value_raw)
    return amounts


def _sum_codes(amounts: dict[str, float], codes: list[str]) -> float:
    total = 0.0
    for code in codes:
        norm = _normalize_code(code)
        total += amounts.get(norm, 0.0)
        if norm != code:
            total += amounts.get(code, 0.0)
    return total


def _sum_range(amounts: dict[str, float], start: int, end: int) -> float:
    return sum(amounts.get(str(i), 0.0) for i in range(start, end + 1))


def extract_business_fields(amounts: dict[str, float]) -> dict[str, float]:
    """Mappe les codes PCMN vers les champs métier Gold."""
    return {
        "chiffre_affaires": amounts.get("70", 0.0),
        "achats": amounts.get("60", 0.0),
        "variation_stocks": amounts.get("71", 0.0),
        "ebit": amounts.get("9901", 0.0),
        "resultat_net": amounts.get("9904", 0.0),
        "tresorerie": _sum_codes(amounts, ["54", "55"]),
        "dettes_financieres": _sum_codes(amounts, ["17", "43"]),
        "fonds_propres": _sum_range(amounts, 10, 15),
        "capital_souscrit": amounts.get("100", 0.0),
    }


def infer_schema_type(amounts: dict[str, float]) -> str:
    """Déduit le type de schéma NBB depuis les codes présents."""
    has_full = any(amounts.get(str(c), 0) != 0 for c in range(20, 80))
    has_micro = amounts.get("70", 0) != 0 and not has_full
    if has_full:
        return "full"
    if has_micro:
        return "micro"
    return "abrege"


def parse_filing(
    content: str | bytes,
    year: int | None = None,
    filename: str | None = None,
) -> dict[str, Any]:
    """Parse un dépôt PCMN complet."""
    amounts = parse_pcmn_csv(content)
    fields = extract_business_fields(amounts)
    resolved_year = year or _year_from_filename(filename)
    return {
        "year": resolved_year,
        "schema_type": infer_schema_type(amounts),
        **fields,
    }


def parse_filing_file(path: Path, year: int | None = None) -> dict[str, Any]:
    content = path.read_bytes()
    return parse_filing(content, year=year, filename=path.name)


def _year_from_filename(filename: str | None) -> int | None:
    if not filename:
        return None
    match = re.search(r"(20\d{2})", filename)
    return int(match.group(1)) if match else None
