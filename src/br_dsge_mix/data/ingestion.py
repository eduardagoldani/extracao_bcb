"""Automated raw macroeconomic data ingestion from BCB/SGS and IBGE/SIDRA (FR-01, FR-02)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
import logging
from pathlib import Path
import sys
from typing import Any
import uuid

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from br_dsge_mix.data.catalog import (
    DEFAULT_SERIES_CATALOG,
    RawObservation,
    RawSeries,
    SeriesSpec,
    SourceProvider,
    compute_observations_checksum,
    get_series_spec,
)
from br_dsge_mix.data.database import (
    CacheIntegrityError,
    CacheNotFoundError,
    RawDataStore,
)

logger = logging.getLogger(__name__)

# Estimation window defined in SRS FR-01 (2008Q1–2026Q4)
DEFAULT_START_DATE = date(2008, 1, 1)
DEFAULT_END_DATE = date(2026, 12, 31)

BCB_SGS_URL_TEMPLATE = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{sgs_code}/dados"
IBGE_SIDRA_URL_TEMPLATE = (
    "https://apisidra.ibge.gov.br/values/t/{table}/n1/all/v/{variable}/p/all/{classification}/{category}"
)

# BCB/SGS enforces a 10-year window limit per query (especially for daily series like Selic 432).
# Chunking in 5-year windows keeps requests reliable and avoids HTTP 406 / timeouts.
BCB_MAX_WINDOW_YEARS = 5

_IBGE_MISSING_MARKERS = frozenset({"", "-", "..", "...", "X", "x", "None", "null"})


class IngestionError(Exception):
    """Base exception raised by the raw data ingestion pipeline."""


class APIRequestError(IngestionError):
    """Raised when an upstream BCB/SGS or IBGE/SIDRA API request fails."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def build_http_session(
    *,
    max_retries: int = 3,
    backoff_factor: float = 0.8,
    user_agent: str = "BR-DSGE-Mix/0.1.0 (+https://github.com/br-dsge-mix)",
) -> requests.Session:
    """Create a requests.Session with exponential backoff for transient HTTP failures."""
    session = requests.Session()
    retry = Retry(
        total=max_retries,
        connect=max_retries,
        read=max_retries,
        status=max_retries,
        backoff_factor=backoff_factor,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(
        {
            "Accept": "application/json",
            "User-Agent": user_agent,
        }
    )
    return session


def split_date_range(
    start_date: date,
    end_date: date,
    *,
    max_years: int = BCB_MAX_WINDOW_YEARS,
) -> list[tuple[date, date]]:
    """Split [start_date, end_date] into contiguous non-overlapping chunks of at most max_years."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date}).")
    if max_years < 1:
        raise ValueError("max_years must be >= 1.")

    chunks: list[tuple[date, date]] = []
    cursor = start_date
    while cursor <= end_date:
        try:
            chunk_end = date(cursor.year + max_years, cursor.month, cursor.day) - timedelta(days=1)
        except ValueError:
            # Handle Feb 29 leap year boundary cleanly
            chunk_end = date(cursor.year + max_years, cursor.month, 28) - timedelta(days=1)
        if chunk_end > end_date:
            chunk_end = end_date
        chunks.append((cursor, chunk_end))
        cursor = chunk_end + timedelta(days=1)
    return chunks


def date_to_quarter_code(d: date) -> str:
    """Convert a calendar date to IBGE/SIDRA YYYYQQ code (e.g., 2008-01-01 -> '200801')."""
    quarter = ((d.month - 1) // 3) + 1
    return f"{d.year}{quarter:02d}"


def _parse_numeric(raw_value: Any) -> float | None:
    if raw_value is None:
        return None
    text = str(raw_value).strip()
    if text in _IBGE_MISSING_MARKERS:
        return None
    normalized = text.replace(",", ".")
    return float(normalized)


class BcbSgsClient:
    """HTTP client for the Central Bank of Brazil (BCB/SGS) REST JSON API."""

    def __init__(
        self,
        session: requests.Session | None = None,
        *,
        timeout: float = 30.0,
        max_window_years: int = BCB_MAX_WINDOW_YEARS,
    ) -> None:
        self.session = session or build_http_session()
        self.timeout = timeout
        self.max_window_years = max_window_years

    def fetch_series(
        self,
        spec: SeriesSpec,
        *,
        start_date: date = DEFAULT_START_DATE,
        end_date: date = DEFAULT_END_DATE,
    ) -> RawSeries:
        """Download a raw time series from BCB/SGS across the requested date window."""
        if spec.provider != SourceProvider.BCB_SGS or spec.sgs_code is None:
            raise ValueError(f"BcbSgsClient cannot fetch non-BCB series '{spec.series_code}'.")

        url = BCB_SGS_URL_TEMPLATE.format(sgs_code=spec.sgs_code)
        chunks = split_date_range(start_date, end_date, max_years=self.max_window_years)
        deduped: dict[str, RawObservation] = {}
        chunk_errors: list[str] = []

        for chunk_start, chunk_end in chunks:
            params = {
                "formato": "json",
                "dataInicial": chunk_start.strftime("%d/%m/%Y"),
                "dataFinal": chunk_end.strftime("%d/%m/%Y"),
            }
            try:
                response = self.session.get(url, params=params, timeout=self.timeout)
            except requests.RequestException as exc:
                raise APIRequestError(
                    f"Network error fetching {spec.series_code} ({chunk_start}..{chunk_end}): {exc}"
                ) from exc

            # BCB/SGS returns 404 when a trailing future sub-window has no published records yet
            if response.status_code == 404:
                logger.debug(
                    "BCB/SGS returned 404 (empty window) for %s [%s..%s]",
                    spec.series_code,
                    chunk_start,
                    chunk_end,
                )
                continue

            if response.status_code != 200:
                chunk_errors.append(
                    f"HTTP {response.status_code} for {chunk_start}..{chunk_end}: {response.text[:200]}"
                )
                continue

            try:
                payload = response.json()
            except ValueError as exc:
                raise APIRequestError(
                    f"Invalid JSON payload from BCB/SGS for {spec.series_code}: {exc}"
                ) from exc

            if isinstance(payload, dict) and payload.get("erro"):
                chunk_errors.append(f"API error payload: {payload}")
                continue
            if not isinstance(payload, list):
                raise APIRequestError(
                    f"Unexpected BCB/SGS response format for {spec.series_code}: {type(payload).__name__}"
                )

            for item in payload:
                raw_date = str(item.get("data", "")).strip()
                if not raw_date:
                    continue
                parsed_date = datetime.strptime(raw_date, "%d/%m/%Y").date().isoformat()
                value = _parse_numeric(item.get("valor"))
                deduped[parsed_date] = RawObservation(
                    period=parsed_date,
                    raw_period=raw_date,
                    value=value,
                )

        if chunk_errors:
            raise APIRequestError(
                f"BCB/SGS errors while fetching {spec.series_code}: {'; '.join(chunk_errors)}"
            )

        if not deduped:
            raise APIRequestError(
                f"BCB/SGS returned zero observations for {spec.series_code} "
                f"in [{start_date.isoformat()}..{end_date.isoformat()}]."
            )

        ordered = tuple(deduped[key] for key in sorted(deduped))
        return RawSeries(
            series_code=spec.series_code,
            provider=spec.provider,
            retrieval_timestamp=_utc_now_iso(),
            frequency=spec.frequency,
            unit=spec.unit,
            source_origin="api",
            start_period=ordered[0].period,
            end_period=ordered[-1].period,
            observations=ordered,
            checksum_sha256=compute_observations_checksum(ordered),
        )


class IbgeSidraClient:
    """HTTP client for the IBGE/SIDRA Quarterly National Accounts JSON API."""

    def __init__(
        self,
        session: requests.Session | None = None,
        *,
        timeout: float = 30.0,
    ) -> None:
        self.session = session or build_http_session()
        self.timeout = timeout

    @staticmethod
    def _detect_period_code_key(header: dict[str, Any]) -> str:
        """Identify which D*C field carries the IBGE quarterly period code (e.g. '200801')."""
        for key, label in header.items():
            if key.startswith("D") and key.endswith("C"):
                label_norm = str(label).lower()
                if "trimestre" in label_norm or "período" in label_norm or "periodo" in label_norm:
                    return key
        # Standard fallback for SIDRA table 1620 URL ordering
        if "D3C" in header:
            return "D3C"
        if "D2C" in header:
            return "D2C"
        raise APIRequestError(
            f"Unable to locate period code column in IBGE/SIDRA header: {list(header.keys())}"
        )

    @staticmethod
    def _format_quarter_period(raw_quarter: str) -> str:
        """Convert SIDRA 'YYYYQQ' (e.g. '200801') into canonical 'YYYYQ#' ('2008Q1')."""
        code = raw_quarter.strip()
        if len(code) != 6 or not code.isdigit():
            raise ValueError(f"Invalid SIDRA quarterly period code: '{raw_quarter}'")
        year = code[:4]
        quarter_num = int(code[4:])
        if quarter_num not in (1, 2, 3, 4):
            raise ValueError(f"Quarter out of range in SIDRA period code: '{raw_quarter}'")
        return f"{year}Q{quarter_num}"

    def fetch_series(
        self,
        spec: SeriesSpec,
        *,
        start_date: date = DEFAULT_START_DATE,
        end_date: date = DEFAULT_END_DATE,
    ) -> RawSeries:
        """Download a raw quarterly series from IBGE/SIDRA and filter to the target window."""
        if spec.provider != SourceProvider.IBGE_SIDRA:
            raise ValueError(f"IbgeSidraClient cannot fetch non-IBGE series '{spec.series_code}'.")

        start_q = date_to_quarter_code(start_date)
        end_q = date_to_quarter_code(end_date)

        url = IBGE_SIDRA_URL_TEMPLATE.format(
            table=spec.sidra_table,
            variable=spec.sidra_variable,
            classification=spec.sidra_classification,
            category=spec.sidra_category,
        )

        try:
            response = self.session.get(url, timeout=self.timeout)
        except requests.RequestException as exc:
            raise APIRequestError(
                f"Network error fetching {spec.series_code} from IBGE/SIDRA: {exc}"
            ) from exc

        if response.status_code != 200:
            raise APIRequestError(
                f"IBGE/SIDRA HTTP {response.status_code} for {spec.series_code}: {response.text[:200]}"
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise APIRequestError(
                f"Invalid JSON payload from IBGE/SIDRA for {spec.series_code}: {exc}"
            ) from exc

        if not isinstance(payload, list) or len(payload) < 2:
            raise APIRequestError(
                f"Empty or malformed IBGE/SIDRA response for {spec.series_code}."
            )

        header = payload[0]
        if not isinstance(header, dict):
            raise APIRequestError(
                f"Expected header dictionary as first element from IBGE/SIDRA for {spec.series_code}."
            )

        period_key = self._detect_period_code_key(header)
        deduped: dict[str, RawObservation] = {}

        for row in payload[1:]:
            if not isinstance(row, dict):
                continue
            raw_quarter = str(row.get(period_key, "")).strip()
            if not raw_quarter or len(raw_quarter) != 6 or not raw_quarter.isdigit():
                continue
            if raw_quarter < start_q or raw_quarter > end_q:
                continue
            canonical_period = self._format_quarter_period(raw_quarter)
            value = _parse_numeric(row.get("V"))
            deduped[canonical_period] = RawObservation(
                period=canonical_period,
                raw_period=raw_quarter,
                value=value,
            )

        if not deduped:
            raise APIRequestError(
                f"IBGE/SIDRA returned zero observations for {spec.series_code} "
                f"in [{start_q}..{end_q}]."
            )

        ordered = tuple(deduped[key] for key in sorted(deduped))
        return RawSeries(
            series_code=spec.series_code,
            provider=spec.provider,
            retrieval_timestamp=_utc_now_iso(),
            frequency=spec.frequency,
            unit=spec.unit,
            source_origin="api",
            start_period=ordered[0].period,
            end_period=ordered[-1].period,
            observations=ordered,
            checksum_sha256=compute_observations_checksum(ordered),
        )


@dataclass
class SeriesIngestionOutcome:
    """Per-series result returned by an ingestion batch run."""

    series_code: str
    status: str  # "success_api" | "fallback_cache" | "cache_only" | "failed"
    source_origin: str | None = None
    row_count: int = 0
    start_period: str | None = None
    end_period: str | None = None
    series: RawSeries | None = None
    error: str | None = None


@dataclass
class IngestionReport:
    """Aggregated audit report for a multi-series extraction run."""

    run_id: str
    started_at: str
    finished_at: str
    outcomes: dict[str, SeriesIngestionOutcome] = field(default_factory=dict)

    @property
    def succeeded(self) -> list[str]:
        return [
            code
            for code, item in self.outcomes.items()
            if item.status in ("success_api", "fallback_cache", "cache_only")
        ]

    @property
    def failed(self) -> list[str]:
        return [code for code, item in self.outcomes.items() if item.status == "failed"]

    @property
    def all_succeeded(self) -> bool:
        return len(self.failed) == 0


class RawDataIngestor:
    """Orchestrates automated extraction (FR-01) with verified local cache fallback (FR-02)."""

    def __init__(
        self,
        store: RawDataStore | None = None,
        *,
        bcb_client: BcbSgsClient | None = None,
        ibge_client: IbgeSidraClient | None = None,
        catalog: Sequence[SeriesSpec] = DEFAULT_SERIES_CATALOG,
    ) -> None:
        self.store = store or RawDataStore()
        self.bcb_client = bcb_client or BcbSgsClient()
        self.ibge_client = ibge_client or IbgeSidraClient()
        self.catalog_map: dict[str, SeriesSpec] = {spec.series_code: spec for spec in catalog}
        self.store.sync_catalog(list(self.catalog_map.values()))

    def _get_spec(self, series_code: str) -> SeriesSpec:
        if series_code in self.catalog_map:
            return self.catalog_map[series_code]
        return get_series_spec(series_code)

    def _fetch_from_api(
        self,
        spec: SeriesSpec,
        *,
        start_date: date,
        end_date: date,
    ) -> RawSeries:
        if spec.provider == SourceProvider.BCB_SGS:
            return self.bcb_client.fetch_series(spec, start_date=start_date, end_date=end_date)
        if spec.provider == SourceProvider.IBGE_SIDRA:
            return self.ibge_client.fetch_series(spec, start_date=start_date, end_date=end_date)
        raise IngestionError(f"Unsupported provider: {spec.provider}")

    def extract_series(
        self,
        series_code: str,
        *,
        start_date: date = DEFAULT_START_DATE,
        end_date: date = DEFAULT_END_DATE,
        allow_fallback: bool = True,
        force_cache: bool = False,
        run_id: str | None = None,
    ) -> RawSeries:
        """Extract a single raw series from its official API or verified local cache."""
        spec = self._get_spec(series_code)
        effective_run_id = run_id or str(uuid.uuid4())
        started_at = _utc_now_iso()

        if force_cache:
            try:
                series = self.store.load_raw_series(spec.series_code, verify_integrity=True)
            except (CacheNotFoundError, CacheIntegrityError) as exc:
                self.store.log_ingestion_run(
                    run_id=effective_run_id,
                    series_code=spec.series_code,
                    started_at=started_at,
                    finished_at=_utc_now_iso(),
                    status="failed",
                    source_origin=None,
                    row_count=0,
                    error_message=str(exc),
                )
                raise IngestionError(str(exc)) from exc

            self.store.log_ingestion_run(
                run_id=effective_run_id,
                series_code=spec.series_code,
                started_at=started_at,
                finished_at=_utc_now_iso(),
                status="cache_only",
                source_origin=series.source_origin,
                row_count=len(series.observations),
            )
            return series

        try:
            series = self._fetch_from_api(spec, start_date=start_date, end_date=end_date)
            self.store.save_raw_series(series)
            self.store.log_ingestion_run(
                run_id=effective_run_id,
                series_code=spec.series_code,
                started_at=started_at,
                finished_at=_utc_now_iso(),
                status="success_api",
                source_origin=series.source_origin,
                row_count=len(series.observations),
            )
            return series
        except APIRequestError as api_exc:
            logger.warning("Upstream API error for %s: %s", spec.series_code, api_exc)
            if not allow_fallback:
                self.store.log_ingestion_run(
                    run_id=effective_run_id,
                    series_code=spec.series_code,
                    started_at=started_at,
                    finished_at=_utc_now_iso(),
                    status="failed",
                    source_origin=None,
                    row_count=0,
                    error_message=str(api_exc),
                )
                raise

            # FR-02: Seamless fallback to verified local snapshot in data/raw/
            try:
                cached_series = self.store.load_raw_series(spec.series_code, verify_integrity=True)
            except (CacheNotFoundError, CacheIntegrityError) as cache_exc:
                combined_msg = f"API failed ({api_exc}); fallback cache unavailable ({cache_exc})"
                self.store.log_ingestion_run(
                    run_id=effective_run_id,
                    series_code=spec.series_code,
                    started_at=started_at,
                    finished_at=_utc_now_iso(),
                    status="failed",
                    source_origin=None,
                    row_count=0,
                    error_message=combined_msg,
                )
                raise IngestionError(combined_msg) from api_exc

            self.store.log_ingestion_run(
                run_id=effective_run_id,
                series_code=spec.series_code,
                started_at=started_at,
                finished_at=_utc_now_iso(),
                status="fallback_cache",
                source_origin=cached_series.source_origin,
                row_count=len(cached_series.observations),
                error_message=f"Fallback triggered after API error: {api_exc}",
            )
            return cached_series

    def extract_all(
        self,
        series_codes: Sequence[str] | None = None,
        *,
        start_date: date = DEFAULT_START_DATE,
        end_date: date = DEFAULT_END_DATE,
        allow_fallback: bool = True,
        force_cache: bool = False,
    ) -> IngestionReport:
        """Extract all requested (or all cataloged) raw series and return an audit report."""
        targets = list(series_codes) if series_codes is not None else list(self.catalog_map.keys())
        run_id = str(uuid.uuid4())
        started_at = _utc_now_iso()
        outcomes: dict[str, SeriesIngestionOutcome] = {}

        for code in targets:
            try:
                series = self.extract_series(
                    code,
                    start_date=start_date,
                    end_date=end_date,
                    allow_fallback=allow_fallback,
                    force_cache=force_cache,
                    run_id=run_id,
                )
                if force_cache:
                    status = "cache_only"
                elif series.source_origin == "local_cache":
                    status = "fallback_cache"
                else:
                    status = "success_api"
                outcomes[code] = SeriesIngestionOutcome(
                    series_code=code,
                    status=status,
                    source_origin=series.source_origin,
                    row_count=len(series.observations),
                    start_period=series.start_period,
                    end_period=series.end_period,
                    series=series,
                )
            except Exception as exc:
                outcomes[code] = SeriesIngestionOutcome(
                    series_code=code,
                    status="failed",
                    error=str(exc),
                )

        return IngestionReport(
            run_id=run_id,
            started_at=started_at,
            finished_at=_utc_now_iso(),
            outcomes=outcomes,
        )


def _parse_iso_date(value: str) -> date:
    return date.fromisoformat(value)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for extracting raw Brazilian macroeconomic series (FR-01, FR-02)."""
    parser = argparse.ArgumentParser(
        prog="br-dsge-extract",
        description="Extract and cache raw BCB/SGS and IBGE/SIDRA macroeconomic series (BR-DSGE-Mix).",
    )
    parser.add_argument(
        "--series",
        nargs="+",
        default=None,
        help="Subset of series codes to extract (default: all registered series).",
    )
    parser.add_argument(
        "--start",
        type=_parse_iso_date,
        default=DEFAULT_START_DATE,
        help=f"Start date in YYYY-MM-DD format (default: {DEFAULT_START_DATE.isoformat()}).",
    )
    parser.add_argument(
        "--end",
        type=_parse_iso_date,
        default=DEFAULT_END_DATE,
        help=f"End date in YYYY-MM-DD format (default: {DEFAULT_END_DATE.isoformat()}).",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=Path("data/raw"),
        help="Directory for verified raw JSON/CSV snapshots (default: data/raw).",
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=Path("data/br_dsge.sqlite"),
        help="Path to SQLite metadata database (default: data/br_dsge.sqlite).",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Read strictly from verified local snapshots in --raw-dir without HTTP calls.",
    )
    parser.add_argument(
        "--no-fallback",
        action="store_true",
        help="Disable FR-02 automatic fallback to local cache when an API fails.",
    )
    parser.add_argument(
        "--list-catalog",
        action="store_true",
        help="Print all registered BCB/SGS and IBGE/SIDRA series and exit.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose debug logging.",
    )

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    if args.list_catalog:
        for spec in DEFAULT_SERIES_CATALOG:
            print(
                f"{spec.series_code:<16} | {spec.provider.value:<10} | "
                f"{spec.frequency.value} | {spec.domain.value:<17} | {spec.name_pt}"
            )
        return 0

    store = RawDataStore(raw_dir=args.raw_dir, db_path=args.db_path)
    ingestor = RawDataIngestor(store=store)
    report = ingestor.extract_all(
        series_codes=args.series,
        start_date=args.start,
        end_date=args.end,
        allow_fallback=not args.no_fallback,
        force_cache=args.offline,
    )

    for code, outcome in report.outcomes.items():
        if outcome.status == "failed":
            print(f"[FAIL] {code:<16} -> {outcome.error}", file=sys.stderr)
        else:
            print(
                f"[OK]   {code:<16} | status={outcome.status:<14} | "
                f"rows={outcome.row_count:<5} | {outcome.start_period}..{outcome.end_period}"
            )

    return 0 if report.all_succeeded else 1


if __name__ == "__main__":
    raise SystemExit(main())
