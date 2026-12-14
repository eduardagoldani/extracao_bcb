"""BR-DSGE-Mix raw data extraction and provisioning subsystem (SRS FR-01, FR-02; SDD §3)."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from br_dsge_mix.data.catalog import (
        DEFAULT_SERIES_CATALOG,
        Frequency,
        RawObservation,
        RawSeries,
        SeriesDomain,
        SeriesSpec,
        SourceProvider,
        compute_observations_checksum,
        get_series_spec,
        list_series_specs,
    )
    from br_dsge_mix.data.database import (
        CacheIntegrityError,
        CacheNotFoundError,
        RawDataStore,
        RawDataStoreError,
    )
    from br_dsge_mix.data.ingestion import (
        DEFAULT_END_DATE,
        DEFAULT_START_DATE,
        APIRequestError,
        BcbSgsClient,
        IbgeSidraClient,
        IngestionError,
        IngestionReport,
        RawDataIngestor,
        SeriesIngestionOutcome,
        split_date_range,
    )
    from br_dsge_mix.data.provider import RawDataProvider

_EXPORTS: dict[str, tuple[str, str]] = {
    "DEFAULT_SERIES_CATALOG": ("br_dsge_mix.data.catalog", "DEFAULT_SERIES_CATALOG"),
    "Frequency": ("br_dsge_mix.data.catalog", "Frequency"),
    "RawObservation": ("br_dsge_mix.data.catalog", "RawObservation"),
    "RawSeries": ("br_dsge_mix.data.catalog", "RawSeries"),
    "SeriesDomain": ("br_dsge_mix.data.catalog", "SeriesDomain"),
    "SeriesSpec": ("br_dsge_mix.data.catalog", "SeriesSpec"),
    "SourceProvider": ("br_dsge_mix.data.catalog", "SourceProvider"),
    "compute_observations_checksum": ("br_dsge_mix.data.catalog", "compute_observations_checksum"),
    "get_series_spec": ("br_dsge_mix.data.catalog", "get_series_spec"),
    "list_series_specs": ("br_dsge_mix.data.catalog", "list_series_specs"),
    "CacheIntegrityError": ("br_dsge_mix.data.database", "CacheIntegrityError"),
    "CacheNotFoundError": ("br_dsge_mix.data.database", "CacheNotFoundError"),
    "RawDataStore": ("br_dsge_mix.data.database", "RawDataStore"),
    "RawDataStoreError": ("br_dsge_mix.data.database", "RawDataStoreError"),
    "APIRequestError": ("br_dsge_mix.data.ingestion", "APIRequestError"),
    "BcbSgsClient": ("br_dsge_mix.data.ingestion", "BcbSgsClient"),
    "DEFAULT_END_DATE": ("br_dsge_mix.data.ingestion", "DEFAULT_END_DATE"),
    "DEFAULT_START_DATE": ("br_dsge_mix.data.ingestion", "DEFAULT_START_DATE"),
    "IbgeSidraClient": ("br_dsge_mix.data.ingestion", "IbgeSidraClient"),
    "IngestionError": ("br_dsge_mix.data.ingestion", "IngestionError"),
    "IngestionReport": ("br_dsge_mix.data.ingestion", "IngestionReport"),
    "RawDataIngestor": ("br_dsge_mix.data.ingestion", "RawDataIngestor"),
    "SeriesIngestionOutcome": ("br_dsge_mix.data.ingestion", "SeriesIngestionOutcome"),
    "split_date_range": ("br_dsge_mix.data.ingestion", "split_date_range"),
    "RawDataProvider": ("br_dsge_mix.data.provider", "RawDataProvider"),
}

__all__ = sorted(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name in _EXPORTS:
        module_name, attr_name = _EXPORTS[name]
        module = import_module(module_name)
        value = getattr(module, attr_name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
