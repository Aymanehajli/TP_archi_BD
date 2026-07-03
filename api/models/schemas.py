"""Schémas Pydantic API."""
from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class SearchResult(BaseModel):
    enterprise_number: str
    name: str | None = None
    status: str | None = None
    juridical_form_label: str | None = None


class YearRatios(BaseModel):
    marge_nette_pct: float | None = None
    roe_pct: float | None = None
    ratio_liquidite: float | None = None
    taux_endettement_pct: float | None = None


class YearData(BaseModel):
    year: int
    ca: float | None = None
    marge_brute: float | None = None
    ebit: float | None = None
    resultat_net: float | None = None
    tresorerie: float | None = None
    dettes_financieres: float | None = None
    fonds_propres: float | None = None
    capital_souscrit: float | None = None
    ratios: YearRatios = Field(default_factory=YearRatios)


class GoldData(BaseModel):
    enterprise_number: str
    years: list[YearData] = []
    schema_type: str | None = None
    last_updated: datetime | None = None


class EnterpriseFiche(BaseModel):
    enterprise_number: str
    name: str | None = None
    status: str | None = None
    status_label: str | None = None
    juridical_form_label: str | None = None
    juridical_situation_label: str | None = None
    start_date: str | None = None
    addresses: list[dict[str, Any]] = []
    activities: list[dict[str, Any]] = []
    gold: GoldData | None = None


class StatutDocument(BaseModel):
    document_id: str | None = None
    title: str | None = None
    date: str | None = None
    url: str | None = None
    type: str | None = None
    raw: dict[str, Any] = Field(default_factory=dict)


class Dirigeant(BaseModel):
    name: str | None = None
    role: str | None = None
    start_date: str | None = None
    end_date: str | None = None


class DirigeantsResponse(BaseModel):
    enterprise_number: str
    dirigeants: list[Dirigeant] = []
    cached: bool = False
