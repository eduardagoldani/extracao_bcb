"""Canonical macroeconomic series catalog and raw data schemas (SDD §3.1)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import hashlib
import json
from typing import Any

import pandas as pd


class SourceProvider(str, Enum):
    """Official Brazilian macroeconomic data providers (SRS §3.2)."""

    BCB_SGS = "BCB_SGS"
    IBGE_SIDRA = "IBGE_SIDRA"


class Frequency(str, Enum):
    """Native publication frequency of a raw time series."""

    DAILY = "D"
    MONTHLY = "M"
    QUARTERLY = "Q"


class SeriesDomain(str, Enum):
    """Economic domain grouping aligned with SRS §3.2."""

    MONETARY = "monetary"
    INFLATION = "inflation"
    FISCAL = "fiscal"
    NATIONAL_ACCOUNTS = "national_accounts"


@dataclass(frozen=True, slots=True)
class SeriesSpec:
    """Metadata specification for a single raw macroeconomic series."""

    series_code: str
    provider: SourceProvider
    name_pt: str
    name_en: str
    domain: SeriesDomain
    frequency: Frequency
    unit: str
    sgs_code: int | None = None
    sidra_table: str | None = None
    sidra_variable: str | None = None
    sidra_classification: str | None = None
    sidra_category: str | None = None
    description: str = ""

    def __post_init__(self) -> None:
        if self.provider == SourceProvider.BCB_SGS and self.sgs_code is None:
            raise ValueError(f"BCB/SGS series {self.series_code} must define sgs_code.")
        if self.provider == SourceProvider.IBGE_SIDRA and not all(
            (self.sidra_table, self.sidra_variable, self.sidra_classification, self.sidra_category)
        ):
            raise ValueError(
                f"IBGE/SIDRA series {self.series_code} must define table, variable, "
                "classification, and category."
            )

    def api_params(self) -> dict[str, Any]:
        """Return provider-specific query parameters for metadata persistence."""
        if self.provider == SourceProvider.BCB_SGS:
            return {"sgs_code": self.sgs_code}
        return {
            "table": self.sidra_table,
            "variable": self.sidra_variable,
            "classification": self.sidra_classification,
            "category": self.sidra_category,
        }


@dataclass(frozen=True, slots=True)
class RawObservation:
    """Single unadjusted observation as extracted from an official API."""

    period: str
    raw_period: str
    value: float | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "period": self.period,
            "raw_period": self.raw_period,
            "value": self.value,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> RawObservation:
        raw_val = payload.get("value")
        return cls(
            period=str(payload["period"]),
            raw_period=str(payload["raw_period"]),
            value=None if raw_val is None else float(raw_val),
        )


def compute_observations_checksum(observations: tuple[RawObservation, ...] | list[RawObservation]) -> str:
    """Compute a deterministic SHA-256 checksum over canonical raw observations."""
    canonical = [
        [obs.period, obs.raw_period, None if obs.value is None else f"{obs.value:.12g}"]
        for obs in observations
    ]
    encoded = json.dumps(canonical, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True, slots=True)
class RawSeries:
    """Canonical immutable Raw Series Schema (SDD §3.1)."""

    series_code: str
    provider: SourceProvider
    retrieval_timestamp: str
    frequency: Frequency
    unit: str
    source_origin: str
    start_period: str
    end_period: str
    observations: tuple[RawObservation, ...]
    checksum_sha256: str

    def verify_checksum(self) -> bool:
        """Verify snapshot integrity against its stored SHA-256 digest."""
        return compute_observations_checksum(self.observations) == self.checksum_sha256

    def to_dataframe(self) -> pd.DataFrame:
        """Return observations as a tidy pandas DataFrame without transformations."""
        rows = [
            {
                "series_code": self.series_code,
                "period": obs.period,
                "raw_period": obs.raw_period,
                "value": obs.value,
                "frequency": self.frequency.value,
                "unit": self.unit,
                "source_origin": self.source_origin,
                "retrieval_timestamp": self.retrieval_timestamp,
            }
            for obs in self.observations
        ]
        return pd.DataFrame(
            rows,
            columns=[
                "series_code",
                "period",
                "raw_period",
                "value",
                "frequency",
                "unit",
                "source_origin",
                "retrieval_timestamp",
            ],
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize the full raw series snapshot to a JSON-compatible dictionary."""
        return {
            "series_code": self.series_code,
            "provider": self.provider.value,
            "retrieval_timestamp": self.retrieval_timestamp,
            "frequency": self.frequency.value,
            "unit": self.unit,
            "source_origin": self.source_origin,
            "start_period": self.start_period,
            "end_period": self.end_period,
            "row_count": len(self.observations),
            "checksum_sha256": self.checksum_sha256,
            "observations": [obs.to_dict() for obs in self.observations],
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any], *, source_origin: str | None = None) -> RawSeries:
        """Deserialize a raw series snapshot dictionary."""
        observations = tuple(RawObservation.from_dict(item) for item in payload["observations"])
        return cls(
            series_code=str(payload["series_code"]),
            provider=SourceProvider(payload["provider"]),
            retrieval_timestamp=str(payload["retrieval_timestamp"]),
            frequency=Frequency(payload["frequency"]),
            unit=str(payload["unit"]),
            source_origin=source_origin or str(payload["source_origin"]),
            start_period=str(payload["start_period"]),
            end_period=str(payload["end_period"]),
            observations=observations,
            checksum_sha256=str(payload["checksum_sha256"]),
        )


DEFAULT_SERIES_CATALOG: tuple[SeriesSpec, ...] = (
    # --- BCB / SGS: Monetary Policy ---
    SeriesSpec(
        series_code="BCB-432",
        provider=SourceProvider.BCB_SGS,
        name_pt="Taxa de juros - Meta Selic definida pelo Copom",
        name_en="Selic Target Interest Rate (Copom)",
        domain=SeriesDomain.MONETARY,
        frequency=Frequency.DAILY,
        unit="% a.a.",
        sgs_code=432,
        description="Taxa básica de juros meta definida pelo Comitê de Política Monetária (BCB/SGS 432).",
    ),
    SeriesSpec(
        series_code="BCB-4189",
        provider=SourceProvider.BCB_SGS,
        name_pt="Taxa de juros - Selic acumulada no mês anualizada base 252",
        name_en="Effective Selic Rate (Monthly Annualized, 252-day basis)",
        domain=SeriesDomain.MONETARY,
        frequency=Frequency.MONTHLY,
        unit="% a.a.",
        sgs_code=4189,
        description="Taxa Selic efetiva acumulada no mês em termos anualizados base 252 (BCB/SGS 4189).",
    ),
    # --- BCB / SGS: Inflation (IPCA Headline, Administered, Market) ---
    SeriesSpec(
        series_code="BCB-433",
        provider=SourceProvider.BCB_SGS,
        name_pt="IPCA - Variação percentual mensal",
        name_en="Headline Consumer Price Index (IPCA - Monthly % Change)",
        domain=SeriesDomain.INFLATION,
        frequency=Frequency.MONTHLY,
        unit="% a.m.",
        sgs_code=433,
        description="Índice Nacional de Preços ao Consumidor Amplo (IPCA) - variação mensal (BCB/SGS 433).",
    ),
    SeriesSpec(
        series_code="BCB-4449",
        provider=SourceProvider.BCB_SGS,
        name_pt="IPCA - Preços monitorados (administrados)",
        name_en="IPCA - Administered Prices (Monthly % Change)",
        domain=SeriesDomain.INFLATION,
        frequency=Frequency.MONTHLY,
        unit="% a.m.",
        sgs_code=4449,
        description="IPCA - Preços monitorados/administrados por contrato - variação mensal (BCB/SGS 4449).",
    ),
    SeriesSpec(
        series_code="BCB-11428",
        provider=SourceProvider.BCB_SGS,
        name_pt="IPCA - Itens livres (preços de mercado)",
        name_en="IPCA - Market/Free Prices (Monthly % Change)",
        domain=SeriesDomain.INFLATION,
        frequency=Frequency.MONTHLY,
        unit="% a.m.",
        sgs_code=11428,
        description="IPCA - Preços livres - variação mensal (BCB/SGS 11428).",
    ),
    # --- BCB / SGS: Fiscal Policy (Debt-to-GDP & Primary Balance) ---
    SeriesSpec(
        series_code="BCB-13762",
        provider=SourceProvider.BCB_SGS,
        name_pt="Dívida bruta do governo geral (% PIB) - Metodologia 2008",
        name_en="General Government Gross Debt (% of GDP, 2008 Methodology)",
        domain=SeriesDomain.FISCAL,
        frequency=Frequency.MONTHLY,
        unit="% PIB",
        sgs_code=13762,
        description="Dívida bruta do governo geral em proporção do PIB - metodologia a partir de 2008 (BCB/SGS 13762).",
    ),
    SeriesSpec(
        series_code="BCB-4513",
        provider=SourceProvider.BCB_SGS,
        name_pt="Dívida líquida do setor público (% PIB) - Consolidado",
        name_en="Public Sector Net Debt (% of GDP, Consolidated)",
        domain=SeriesDomain.FISCAL,
        frequency=Frequency.MONTHLY,
        unit="% PIB",
        sgs_code=4513,
        description="Dívida líquida do setor público consolidado em proporção do PIB (BCB/SGS 4513).",
    ),
    SeriesSpec(
        series_code="BCB-5793",
        provider=SourceProvider.BCB_SGS,
        name_pt="NFSP - Resultado primário acumulado em 12 meses (% PIB) - Consolidado",
        name_en="Public Sector Primary Fiscal Balance (12-Month % of GDP, Consolidated)",
        domain=SeriesDomain.FISCAL,
        frequency=Frequency.MONTHLY,
        unit="% PIB",
        sgs_code=5793,
        description=(
            "Necessidade de financiamento do setor público sem desvalorização cambial - "
            "fluxo acumulado em 12 meses - resultado primário (% PIB) (BCB/SGS 5793)."
        ),
    ),
    # --- IBGE / SIDRA: Quarterly National Accounts (Table 1620, Unadjusted Volume Index) ---
    SeriesSpec(
        series_code="IBGE-1620-90707",
        provider=SourceProvider.IBGE_SIDRA,
        name_pt="PIB a preços de mercado - Índice de volume trimestral (sem ajuste sazonal)",
        name_en="GDP at Market Prices - Quarterly Volume Index (Unadjusted)",
        domain=SeriesDomain.NATIONAL_ACCOUNTS,
        frequency=Frequency.QUARTERLY,
        unit="Índice (1995=100)",
        sidra_table="1620",
        sidra_variable="583",
        sidra_classification="c11255",
        sidra_category="90707",
        description="Contas Nacionais Trimestrais - Série encadeada do índice de volume sem ajuste sazonal (SIDRA 1620).",
    ),
    SeriesSpec(
        series_code="IBGE-1620-93404",
        provider=SourceProvider.IBGE_SIDRA,
        name_pt="Despesa de consumo das famílias - Índice de volume trimestral (sem ajuste sazonal)",
        name_en="Household Final Consumption Expenditure - Quarterly Volume Index (Unadjusted)",
        domain=SeriesDomain.NATIONAL_ACCOUNTS,
        frequency=Frequency.QUARTERLY,
        unit="Índice (1995=100)",
        sidra_table="1620",
        sidra_variable="583",
        sidra_classification="c11255",
        sidra_category="93404",
        description="Contas Nacionais Trimestrais - Consumo das famílias sem ajuste sazonal (SIDRA 1620).",
    ),
    SeriesSpec(
        series_code="IBGE-1620-93406",
        provider=SourceProvider.IBGE_SIDRA,
        name_pt="Formação Bruta de Capital Fixo (FBCF) - Índice de volume trimestral (sem ajuste sazonal)",
        name_en="Gross Fixed Capital Formation (GFCF) - Quarterly Volume Index (Unadjusted)",
        domain=SeriesDomain.NATIONAL_ACCOUNTS,
        frequency=Frequency.QUARTERLY,
        unit="Índice (1995=100)",
        sidra_table="1620",
        sidra_variable="583",
        sidra_classification="c11255",
        sidra_category="93406",
        description="Contas Nacionais Trimestrais - Formação Bruta de Capital Fixo sem ajuste sazonal (SIDRA 1620).",
    ),
    SeriesSpec(
        series_code="IBGE-1620-93405",
        provider=SourceProvider.IBGE_SIDRA,
        name_pt="Despesa de consumo da administração pública - Índice de volume trimestral (sem ajuste sazonal)",
        name_en="Government Final Consumption Expenditure - Quarterly Volume Index (Unadjusted)",
        domain=SeriesDomain.NATIONAL_ACCOUNTS,
        frequency=Frequency.QUARTERLY,
        unit="Índice (1995=100)",
        sidra_table="1620",
        sidra_variable="583",
        sidra_classification="c11255",
        sidra_category="93405",
        description="Contas Nacionais Trimestrais - Consumo da administração pública sem ajuste sazonal (SIDRA 1620).",
    ),
)

_CATALOG_BY_CODE: dict[str, SeriesSpec] = {spec.series_code: spec for spec in DEFAULT_SERIES_CATALOG}


def get_series_spec(series_code: str) -> SeriesSpec:
    """Return the canonical specification for a registered series code."""
    try:
        return _CATALOG_BY_CODE[series_code]
    except KeyError as exc:
        available = ", ".join(sorted(_CATALOG_BY_CODE))
        raise KeyError(
            f"Unknown series_code '{series_code}'. Registered codes: {available}"
        ) from exc


def list_series_specs(
    *,
    provider: SourceProvider | None = None,
    domain: SeriesDomain | None = None,
) -> list[SeriesSpec]:
    """List registered series specifications optionally filtered by provider or domain."""
    specs = list(DEFAULT_SERIES_CATALOG)
    if provider is not None:
        specs = [spec for spec in specs if spec.provider == provider]
    if domain is not None:
        specs = [spec for spec in specs if spec.domain == domain]
    return specs
