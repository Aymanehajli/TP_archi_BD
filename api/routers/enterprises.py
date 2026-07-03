"""Fiche entreprise — Silver + Gold."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException

from api.dependencies import format_bce_dotted, get_repos, normalize_bce
from api.models.schemas import EnterpriseFiche, GoldData, YearData, YearRatios
from api.routers.search import _primary_name

router = APIRouter(prefix="/enterprises", tags=["enterprises"])


def _serialize_gold(gold_doc: dict | None) -> GoldData | None:
    if not gold_doc:
        return None
    years = []
    for y in gold_doc.get("years", []):
        ratios_raw = y.get("ratios", {})
        years.append(
            YearData(
                year=y["year"],
                ca=y.get("ca"),
                marge_brute=y.get("marge_brute"),
                ebit=y.get("ebit"),
                resultat_net=y.get("resultat_net"),
                tresorerie=y.get("tresorerie"),
                dettes_financieres=y.get("dettes_financieres"),
                fonds_propres=y.get("fonds_propres"),
                capital_souscrit=y.get("capital_souscrit"),
                ratios=YearRatios(**ratios_raw) if ratios_raw else YearRatios(),
            )
        )
    return GoldData(
        enterprise_number=gold_doc.get("enterprise_number", ""),
        years=years,
        schema_type=gold_doc.get("schema_type"),
        last_updated=gold_doc.get("last_updated"),
    )


@router.get("/{bce}", response_model=EnterpriseFiche)
def get_enterprise(bce: str):
    repos = get_repos()
    bce_norm = normalize_bce(bce)
    dotted = format_bce_dotted(bce_norm)

    silver_doc = repos["silver"].col.find_one(
        {"$or": [{"EnterpriseNumber": dotted}, {"EnterpriseNumber": bce_norm}]},
        {"_id": 0},
    )
    if not silver_doc:
        raise HTTPException(status_code=404, detail="Entreprise introuvable")

    gold_doc = repos["gold"].get(bce_norm)

    return EnterpriseFiche(
        enterprise_number=bce_norm,
        name=_primary_name(silver_doc),
        status=silver_doc.get("Status"),
        status_label=silver_doc.get("StatusLabel"),
        juridical_form_label=silver_doc.get("JuridicalFormLabel"),
        juridical_situation_label=silver_doc.get("JuridicalSituationLabel"),
        start_date=silver_doc.get("StartDate"),
        addresses=silver_doc.get("addresses", []),
        activities=silver_doc.get("activities", []),
        gold=_serialize_gold(gold_doc),
    )
