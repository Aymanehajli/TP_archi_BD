"""Calcul des ratios financiers Gold."""
from __future__ import annotations

from typing import Any


def _safe_div(numerator: float | None, denominator: float | None) -> float | None:
    if numerator is None or denominator is None or denominator == 0:
        return None
    return numerator / denominator


def compute_ratios(fields: dict[str, float]) -> dict[str, float | None]:
    ca = fields.get("chiffre_affaires", 0.0)
    achats = fields.get("achats", 0.0)
    variation = fields.get("variation_stocks", 0.0)
    resultat_net = fields.get("resultat_net", 0.0)
    fonds_propres = fields.get("fonds_propres", 0.0)
    tresorerie = fields.get("tresorerie", 0.0)
    dettes = fields.get("dettes_financieres", 0.0)

    marge_brute = ca - achats + variation
    marge_nette = _safe_div(resultat_net, ca)
    roe = _safe_div(resultat_net, fonds_propres)
    liquidite = _safe_div(tresorerie, dettes)
    endettement = _safe_div(dettes, fonds_propres)
    return {
        "marge_brute": marge_brute,
        "marge_nette_pct": marge_nette * 100 if marge_nette is not None else None,
        "roe_pct": roe * 100 if roe is not None else None,
        "ratio_liquidite": liquidite,
        "taux_endettement_pct": endettement * 100 if endettement is not None else None,
    }


def build_year_entry(fields: dict[str, float], year: int, schema_type: str) -> dict[str, Any]:
    ratios = compute_ratios(fields)
    marge_brute = ratios.pop("marge_brute")
    return {
        "year": year,
        "ca": fields.get("chiffre_affaires"),
        "achats": fields.get("achats"),
        "variation_stocks": fields.get("variation_stocks"),
        "marge_brute": marge_brute,
        "ebit": fields.get("ebit"),
        "resultat_net": fields.get("resultat_net"),
        "tresorerie": fields.get("tresorerie"),
        "dettes_financieres": fields.get("dettes_financieres"),
        "fonds_propres": fields.get("fonds_propres"),
        "capital_souscrit": fields.get("capital_souscrit"),
        "ratios": ratios,
        "schema_type": schema_type,
    }


def consolidate_gold_document(
    enterprise_number: str,
    year_entries: list[dict[str, Any]],
) -> dict[str, Any]:
    """Consolide tous les exercices en un document hotel_gold."""
    from datetime import datetime, timezone

    sorted_years = sorted(year_entries, key=lambda y: y["year"])
    schema_types = {y.get("schema_type", "abrege") for y in sorted_years}
    if "full" in schema_types:
        schema_type = "full"
    elif "abrege" in schema_types:
        schema_type = "abrege"
    else:
        schema_type = "micro"

    return {
        "enterprise_number": enterprise_number.replace(".", ""),
        "years": sorted_years,
        "schema_type": schema_type,
        "last_updated": datetime.now(timezone.utc),
    }
