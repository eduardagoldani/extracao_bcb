"""Raw macroeconomic data provisioning layer for downstream consumers."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
import json
from pathlib import Path
from typing import Any

import pandas as pd

from br_dsge_mix.data.catalog import (
    DEFAULT_SERIES_CATALOG,
    RawSeries,
    SeriesDomain,
    SeriesSpec,
    SourceProvider,
)
from br_dsge_mix.data.database import (
    CacheNotFoundError,
    RawDataStore,
)
from br_dsge_mix.data.ingestion import (
    DEFAULT_END_DATE,
    DEFAULT_START_DATE,
    IngestionReport,
    RawDataIngestor,
)


class RawDataProvider:
    """High-level read/provisioning interface exposing raw BCB/SGS and IBGE/SIDRA series.

    Guarantees that all returned series remain strictly raw (no seasonal adjustment,
    no detrending, no resampling, no demeaning) while offering transparent local-cache-first
    reproducibility and optional live refresh from official APIs.
    """

    def __init__(
        self,
        raw_dir: str | Path = Path("data/raw"),
        db_path: str | Path = Path("data/br_dsge.sqlite"),
        *,
        ingestor: RawDataIngestor | None = None,
        catalog: Sequence[SeriesSpec] = DEFAULT_SERIES_CATALOG,
    ) -> None:
        if ingestor is not None:
            self.ingestor = ingestor
            self.store = ingestor.store
        else:
            self.store = RawDataStore(raw_dir=raw_dir, db_path=db_path)
            self.ingestor = RawDataIngestor(store=self.store, catalog=catalog)

    def sync_all(
        self,
        series_codes: Sequence[str] | None = None,
        *,
        start_date: date = DEFAULT_START_DATE,
        end_date: date = DEFAULT_END_DATE,
        allow_fallback: bool = True,
        force_cache: bool = False,
    ) -> IngestionReport:
        """Populate or refresh local raw snapshots and SQLite metadata."""
        return self.ingestor.extract_all(
            series_codes=series_codes,
            start_date=start_date,
            end_date=end_date,
            allow_fallback=allow_fallback,
            force_cache=force_cache,
        )

    def list_available_series(
        self,
        *,
        provider: SourceProvider | None = None,
        domain: SeriesDomain | None = None,
    ) -> pd.DataFrame:
        """Return catalog metadata enriched with local raw snapshot availability."""
        df = self.store.get_catalog_df()
        if provider is not None:
            df = df[df["provider"] == provider.value]
        if domain is not None:
            df = df[df["domain"] == domain.value]
        return df.reset_index(drop=True)

    def get_series(
        self,
        series_code: str,
        *,
        refresh: bool = False,
        allow_api_fetch: bool = True,
        start_date: date = DEFAULT_START_DATE,
        end_date: date = DEFAULT_END_DATE,
    ) -> RawSeries:
        """Retrieve a single raw series in its canonical RawSeries representation.

        - If `refresh=False` (default) and a verified local snapshot exists in `data/raw/`,
          returns the cached snapshot immediately without network I/O.
        - If `refresh=True` or no local snapshot exists and `allow_api_fetch=True`, fetches
          from the official API (with FR-02 fallback to local cache if `refresh=True` fails).
        - If `allow_api_fetch=False`, reads strictly from verified local cache.
        """
        if not refresh and self.store.has_snapshot(series_code):
            return self.store.load_raw_series(series_code, verify_integrity=True)

        if not allow_api_fetch:
            return self.store.load_raw_series(series_code, verify_integrity=True)

        return self.ingestor.extract_series(
            series_code,
            start_date=start_date,
            end_date=end_date,
            allow_fallback=True,
            force_cache=False,
        )

    def get_dataframe(
        self,
        series_code: str,
        *,
        refresh: bool = False,
        allow_api_fetch: bool = True,
        start_date: date = DEFAULT_START_DATE,
        end_date: date = DEFAULT_END_DATE,
    ) -> pd.DataFrame:
        """Retrieve a single raw series as a tidy pandas DataFrame."""
        series = self.get_series(
            series_code,
            refresh=refresh,
            allow_api_fetch=allow_api_fetch,
            start_date=start_date,
            end_date=end_date,
        )
        return series.to_dataframe()

    def get_dataset(
        self,
        series_codes: Sequence[str] | None = None,
        *,
        provider: SourceProvider | None = None,
        domain: SeriesDomain | None = None,
        refresh: bool = False,
        allow_api_fetch: bool = True,
        start_date: date = DEFAULT_START_DATE,
        end_date: date = DEFAULT_END_DATE,
    ) -> dict[str, pd.DataFrame]:
        """Return a dictionary of raw DataFrames keyed by series_code at native frequencies."""
        if series_codes is not None:
            codes = list(series_codes)
        else:
            catalog_df = self.list_available_series(provider=provider, domain=domain)
            codes = catalog_df["series_code"].tolist()

        return {
            code: self.get_dataframe(
                code,
                refresh=refresh,
                allow_api_fetch=allow_api_fetch,
                start_date=start_date,
                end_date=end_date,
            )
            for code in codes
        }

    def export_manifest(self, output_path: str | Path | None = None) -> dict[str, Any]:
        """Build (and optionally write) a JSON manifest of all locally stored raw snapshots."""
        snapshots = self.store.list_snapshots()
        manifest: dict[str, Any] = {
            "raw_dir": str(self.store.raw_dir),
            "db_path": str(self.store.db_path),
            "snapshot_count": len(snapshots),
            "snapshots": snapshots,
        }
        if output_path is not None:
            path = Path(output_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        return manifest

    def require_offline_ready(self, series_codes: Sequence[str] | None = None) -> list[str]:
        """Verify that every requested series has a valid checksum-verified local snapshot."""
        targets = (
            list(series_codes)
            if series_codes is not None
            else list(self.ingestor.catalog_map.keys())
        )
        verified: list[str] = []
        missing: list[str] = []
        for code in targets:
            try:
                self.store.load_raw_series(code, verify_integrity=True)
                verified.append(code)
            except CacheNotFoundError:
                missing.append(code)
        if missing:
            raise CacheNotFoundError(
                f"Offline raw cache is incomplete; missing snapshots for: {', '.join(missing)}"
            )
        return verified
