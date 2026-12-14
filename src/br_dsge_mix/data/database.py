"""SQLite metadata catalog and verified raw snapshot persistence (SDD §3.2, FR-02)."""

from __future__ import annotations

from collections.abc import Sequence
import csv
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any

import pandas as pd

from br_dsge_mix.data.catalog import (
    DEFAULT_SERIES_CATALOG,
    RawSeries,
    SeriesSpec,
)


class RawDataStoreError(Exception):
    """Base exception for raw snapshot storage and catalog operations."""


class CacheNotFoundError(RawDataStoreError):
    """Raised when a requested raw snapshot is not present in local cache."""


class CacheIntegrityError(RawDataStoreError):
    """Raised when a local raw snapshot fails SHA-256 or schema verification."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _atomic_write_text(target: Path, content: str, encoding: str = "utf-8") -> None:
    """Atomically write text content via a same-directory temporary file."""
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding=encoding, newline="") as handle:
            handle.write(content)
        tmp_path.replace(target)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


class RawDataStore:
    """Manages verified raw snapshots in data/raw/ and SQLite metadata in data/br_dsge.sqlite."""

    def __init__(
        self,
        raw_dir: str | Path = Path("data/raw"),
        db_path: str | Path = Path("data/br_dsge.sqlite"),
    ) -> None:
        self.raw_dir = Path(raw_dir)
        self.db_path = Path(db_path)
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        return conn

    def init_db(self) -> None:
        """Create relational metadata and audit tables if they do not exist."""
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS series_catalog (
                    series_code TEXT PRIMARY KEY,
                    provider TEXT NOT NULL,
                    name_pt TEXT NOT NULL,
                    name_en TEXT NOT NULL,
                    domain TEXT NOT NULL,
                    frequency TEXT NOT NULL,
                    unit TEXT NOT NULL,
                    api_params_json TEXT NOT NULL,
                    description TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS raw_snapshots (
                    series_code TEXT PRIMARY KEY,
                    retrieval_timestamp TEXT NOT NULL,
                    source_origin TEXT NOT NULL,
                    start_period TEXT NOT NULL,
                    end_period TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    checksum_sha256 TEXT NOT NULL,
                    json_path TEXT NOT NULL,
                    csv_path TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    FOREIGN KEY (series_code) REFERENCES series_catalog(series_code)
                        ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS ingestion_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    series_code TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    finished_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    source_origin TEXT,
                    row_count INTEGER NOT NULL DEFAULT 0,
                    error_message TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_ingestion_runs_series
                    ON ingestion_runs(series_code, started_at DESC);
                """
            )

    def sync_catalog(self, specs: Sequence[SeriesSpec] = DEFAULT_SERIES_CATALOG) -> None:
        """Upsert canonical series metadata into SQLite."""
        now = _utc_now_iso()
        rows = [
            (
                spec.series_code,
                spec.provider.value,
                spec.name_pt,
                spec.name_en,
                spec.domain.value,
                spec.frequency.value,
                spec.unit,
                json.dumps(spec.api_params(), sort_keys=True),
                spec.description,
                now,
            )
            for spec in specs
        ]
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO series_catalog (
                    series_code, provider, name_pt, name_en, domain,
                    frequency, unit, api_params_json, description, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(series_code) DO UPDATE SET
                    provider = excluded.provider,
                    name_pt = excluded.name_pt,
                    name_en = excluded.name_en,
                    domain = excluded.domain,
                    frequency = excluded.frequency,
                    unit = excluded.unit,
                    api_params_json = excluded.api_params_json,
                    description = excluded.description,
                    updated_at = excluded.updated_at
                """,
                rows,
            )

    def json_snapshot_path(self, series_code: str) -> Path:
        """Return canonical JSON cache path for a series."""
        safe_code = series_code.replace("/", "_")
        return self.raw_dir / f"{safe_code}.json"

    def csv_snapshot_path(self, series_code: str) -> Path:
        """Return canonical CSV cache path for a series."""
        safe_code = series_code.replace("/", "_")
        return self.raw_dir / f"{safe_code}.csv"

    def has_snapshot(self, series_code: str) -> bool:
        """Return True if a local JSON raw snapshot exists for the series."""
        return self.json_snapshot_path(series_code).is_file()

    def save_raw_series(self, series: RawSeries) -> tuple[Path, Path]:
        """Persist a verified raw series snapshot in JSON + CSV and update SQLite registry."""
        if not series.verify_checksum():
            raise CacheIntegrityError(
                f"Refusing to persist raw series '{series.series_code}': checksum mismatch."
            )

        json_path = self.json_snapshot_path(series.series_code)
        csv_path = self.csv_snapshot_path(series.series_code)

        # 1. Atomic write of full JSON schema snapshot
        json_payload = json.dumps(series.to_dict(), indent=2, ensure_ascii=False) + "\n"
        _atomic_write_text(json_path, json_payload)

        # 2. Atomic write of raw tabular CSV snapshot
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["period", "raw_period", "value"])
        for obs in series.observations:
            writer.writerow([obs.period, obs.raw_period, "" if obs.value is None else repr(obs.value)])
        _atomic_write_text(csv_path, buf.getvalue())

        # 3. Update SQLite snapshot registry (ensuring series_catalog row exists)
        now = _utc_now_iso()
        with self._connect() as conn:
            exists = conn.execute(
                "SELECT 1 FROM series_catalog WHERE series_code = ?",
                (series.series_code,),
            ).fetchone()
            if exists is None:
                # Register minimal metadata if a custom unregistered series is saved
                conn.execute(
                    """
                    INSERT INTO series_catalog (
                        series_code, provider, name_pt, name_en, domain,
                        frequency, unit, api_params_json, description, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        series.series_code,
                        series.provider.value,
                        series.series_code,
                        series.series_code,
                        "custom",
                        series.frequency.value,
                        series.unit,
                        "{}",
                        "Custom unregistered raw series",
                        now,
                    ),
                )

            conn.execute(
                """
                INSERT INTO raw_snapshots (
                    series_code, retrieval_timestamp, source_origin,
                    start_period, end_period, row_count, checksum_sha256,
                    json_path, csv_path, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(series_code) DO UPDATE SET
                    retrieval_timestamp = excluded.retrieval_timestamp,
                    source_origin = excluded.source_origin,
                    start_period = excluded.start_period,
                    end_period = excluded.end_period,
                    row_count = excluded.row_count,
                    checksum_sha256 = excluded.checksum_sha256,
                    json_path = excluded.json_path,
                    csv_path = excluded.csv_path,
                    updated_at = excluded.updated_at
                """,
                (
                    series.series_code,
                    series.retrieval_timestamp,
                    series.source_origin,
                    series.start_period,
                    series.end_period,
                    len(series.observations),
                    series.checksum_sha256,
                    str(json_path),
                    str(csv_path),
                    now,
                ),
            )

        return json_path, csv_path

    def load_raw_series(self, series_code: str, *, verify_integrity: bool = True) -> RawSeries:
        """Load a verified raw snapshot from data/raw/ (FR-02)."""
        json_path = self.json_snapshot_path(series_code)
        if not json_path.is_file():
            raise CacheNotFoundError(
                f"No local raw snapshot found for '{series_code}' at '{json_path}'."
            )

        try:
            payload = json.loads(json_path.read_text(encoding="utf-8"))
            series = RawSeries.from_dict(payload, source_origin="local_cache")
        except (OSError, json.JSONDecodeError, KeyError, ValueError, TypeError) as exc:
            raise CacheIntegrityError(
                f"Corrupted or malformed raw snapshot for '{series_code}' at '{json_path}': {exc}"
            ) from exc

        if verify_integrity and not series.verify_checksum():
            raise CacheIntegrityError(
                f"Checksum verification failed for local snapshot '{series_code}' at '{json_path}'."
            )

        return series

    def log_ingestion_run(
        self,
        *,
        run_id: str,
        series_code: str,
        started_at: str,
        finished_at: str,
        status: str,
        source_origin: str | None,
        row_count: int = 0,
        error_message: str | None = None,
    ) -> None:
        """Record an extraction audit log entry in SQLite."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_runs (
                    run_id, series_code, started_at, finished_at,
                    status, source_origin, row_count, error_message
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    series_code,
                    started_at,
                    finished_at,
                    status,
                    source_origin,
                    row_count,
                    error_message,
                ),
            )

    def list_snapshots(self) -> list[dict[str, Any]]:
        """List all persisted snapshots registered in SQLite."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT
                    s.series_code,
                    c.provider,
                    c.domain,
                    c.frequency,
                    c.unit,
                    c.name_pt,
                    c.name_en,
                    s.retrieval_timestamp,
                    s.source_origin,
                    s.start_period,
                    s.end_period,
                    s.row_count,
                    s.checksum_sha256,
                    s.json_path,
                    s.csv_path
                FROM raw_snapshots s
                JOIN series_catalog c ON c.series_code = s.series_code
                ORDER BY s.series_code
                """
            ).fetchall()
        return [dict(row) for row in rows]

    def get_catalog_df(self) -> pd.DataFrame:
        """Return the series catalog joined with local snapshot availability as a DataFrame."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT
                    c.series_code,
                    c.provider,
                    c.domain,
                    c.frequency,
                    c.unit,
                    c.name_pt,
                    c.name_en,
                    s.retrieval_timestamp,
                    s.start_period,
                    s.end_period,
                    s.row_count,
                    s.checksum_sha256,
                    CASE WHEN s.series_code IS NOT NULL THEN 1 ELSE 0 END AS has_snapshot
                FROM series_catalog c
                LEFT JOIN raw_snapshots s ON c.series_code = s.series_code
                ORDER BY c.domain, c.series_code
                """
            ).fetchall()
        columns = [
            "series_code",
            "provider",
            "domain",
            "frequency",
            "unit",
            "name_pt",
            "name_en",
            "retrieval_timestamp",
            "start_period",
            "end_period",
            "row_count",
            "checksum_sha256",
            "has_snapshot",
        ]
        df = pd.DataFrame([dict(row) for row in rows], columns=columns)
        if not df.empty:
            df["has_snapshot"] = df["has_snapshot"].astype(bool)
        return df

    def get_ingestion_history(
        self,
        *,
        series_code: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Return recent ingestion audit log entries."""
        with self._connect() as conn:
            if series_code is not None:
                rows = conn.execute(
                    """
                    SELECT * FROM ingestion_runs
                    WHERE series_code = ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (series_code, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM ingestion_runs
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
        return [dict(row) for row in rows]
