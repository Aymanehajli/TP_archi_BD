#!/usr/bin/env python3
"""Tests unitaires pipeline Gold."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.gold_ratios import build_year_entry, compute_ratios, consolidate_gold_document
from src.pcmn_parser import extract_business_fields, parse_pcmn_csv

SAMPLE_CSV = """70;1000000
60;400000
71;50000
9901;150000
9904;80000
54;200000
55;50000
17;100000
43;50000
10;300000
11;50000
100;100000
"""


def test_parse_pcmn():
    amounts = parse_pcmn_csv(SAMPLE_CSV)
    assert amounts["70"] == 1_000_000
    assert amounts["60"] == 400_000
    fields = extract_business_fields(amounts)
    assert fields["chiffre_affaires"] == 1_000_000
    assert fields["tresorerie"] == 250_000
    assert fields["dettes_financieres"] == 150_000
    assert fields["fonds_propres"] == 300_000 + 50_000


def test_compute_ratios():
    fields = {
        "chiffre_affaires": 1_000_000,
        "achats": 400_000,
        "variation_stocks": 50_000,
        "resultat_net": 80_000,
        "fonds_propres": 350_000,
        "tresorerie": 250_000,
        "dettes_financieres": 150_000,
    }
    ratios = compute_ratios(fields)
    assert ratios["marge_brute"] == 650_000
    assert abs(ratios["marge_nette_pct"] - 8.0) < 0.01
    assert abs(ratios["roe_pct"] - 80_000 / 350_000 * 100) < 0.01
    assert abs(ratios["ratio_liquidite"] - 250_000 / 150_000) < 0.01
    assert abs(ratios["taux_endettement_pct"] - 150_000 / 350_000 * 100) < 0.01


def test_consolidate_multi_year():
    entry_2023 = build_year_entry(
        {"chiffre_affaires": 500_000, "achats": 200_000, "variation_stocks": 0,
         "ebit": 50_000, "resultat_net": 30_000, "tresorerie": 100_000,
         "dettes_financieres": 50_000, "fonds_propres": 200_000, "capital_souscrit": 100_000},
        year=2023, schema_type="full",
    )
    entry_2024 = build_year_entry(
        {"chiffre_affaires": 600_000, "achats": 250_000, "variation_stocks": 10_000,
         "ebit": 60_000, "resultat_net": 40_000, "tresorerie": 120_000,
         "dettes_financieres": 60_000, "fonds_propres": 220_000, "capital_souscrit": 100_000},
        year=2024, schema_type="full",
    )
    doc = consolidate_gold_document("0878065378", [entry_2024, entry_2023])
    assert doc["enterprise_number"] == "0878065378"
    assert len(doc["years"]) == 2
    assert doc["years"][0]["year"] == 2023
    assert doc["years"][1]["year"] == 2024
    assert doc["schema_type"] == "full"


def main():
    test_parse_pcmn()
    test_compute_ratios()
    test_consolidate_multi_year()
    print("Tous les tests Gold OK")


if __name__ == "__main__":
    main()
