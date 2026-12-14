"""Unit and mocked integration tests for BR-DSGE-Mix raw extraction module (FR-01, FR-02)."""

from __future__ import annotations

from datetime import date
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock

import requests

from br_dsge_mix.data import (
    APIRequestError,
    BcbSgsClient,
    CacheIntegrityError,
    CacheNotFoundError,
    DEFAULT_SERIES_CATALOG,
    Frequency,
    IbgeSidraClient,
    IngestionError,
    RawDataIngestor,
    RawDataProvider,
    RawDataStore,
    SeriesDomain,
    SourceProvider,
    get_series_spec,
    list_series_specs,
    split_date_range,
)
from br_dsge_mix.data.ingestion import main as cli_main


def _mock_response(status_code: int = 200, payload: object = None, text: str = "") -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text or (json.dumps(payload) if payload is not None else "")
    resp.json.return_value = payload
    return resp


class TestCatalogAndDateChunking(unittest.TestCase):
    def test_catalog_covers_all_srs_required_indicators(self) -> None:
        codes = {spec.series_code for spec in DEFAULT_SERIES_CATALOG}
        expected = {
            "BCB-432",          # Selic target
            "BCB-4189",         # Selic monthly annualized
            "BCB-433",          # IPCA headline
            "BCB-4449",         # IPCA administered
            "BCB-11428",        # IPCA market/free
            "BCB-13762",        # Gross debt-to-GDP
            "BCB-4513",         # Net debt-to-GDP
            "BCB-5793",         # Primary fiscal balance
            "IBGE-1620-90707",  # GDP
            "IBGE-1620-93404",  # Household consumption
            "IBGE-1620-93406",  # Gross fixed capital formation
            "IBGE-1620-93405",  # Government consumption
        }
        self.assertTrue(expected.issubset(codes))

    def test_list_series_specs_filters(self) -> None:
        ibge_specs = list_series_specs(provider=SourceProvider.IBGE_SIDRA)
        self.assertEqual(len(ibge_specs), 4)
        self.assertTrue(all(s.frequency == Frequency.QUARTERLY for s in ibge_specs))

        fiscal_specs = list_series_specs(domain=SeriesDomain.FISCAL)
        self.assertEqual({s.series_code for s in fiscal_specs}, {"BCB-13762", "BCB-4513", "BCB-5793"})

    def test_split_date_range_covers_2008_to_2026_without_gaps(self) -> None:
        start = date(2008, 1, 1)
        end = date(2026, 12, 31)
        chunks = split_date_range(start, end, max_years=5)

        self.assertEqual(len(chunks), 4)
        self.assertEqual(chunks[0][0], start)
        self.assertEqual(chunks[-1][1], end)
        for prev, curr in zip(chunks, chunks[1:]):
            self.assertEqual((curr[0] - prev[1]).days, 1)
            self.assertLessEqual((prev[1] - prev[0]).days, 5 * 366)

    def test_split_date_range_handles_leap_day_and_invalid_bounds(self) -> None:
        chunks = split_date_range(date(2008, 2, 29), date(2015, 3, 1), max_years=5)
        self.assertEqual(chunks[0][0], date(2008, 2, 29))
        self.assertEqual(chunks[-1][1], date(2015, 3, 1))
        with self.assertRaises(ValueError):
            split_date_range(date(2020, 1, 1), date(2019, 12, 31))


class TestApiClients(unittest.TestCase):
    def test_bcb_client_fetches_chunks_deduplicates_and_handles_trailing_404(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.get.side_effect = [
            _mock_response(200, [{"data": "02/01/2008", "valor": "11.25"}, {"data": "01/02/2008", "valor": "11,25"}]),
            _mock_response(200, [{"data": "02/01/2008", "valor": "11.25"}, {"data": "01/01/2014", "valor": "10.00"}]),
            _mock_response(200, [{"data": "01/06/2020", "valor": "2.25"}]),
            _mock_response(404, text="Not Found"),
        ]

        client = BcbSgsClient(session=session, max_window_years=5)
        spec = get_series_spec("BCB-432")
        series = client.fetch_series(spec, start_date=date(2008, 1, 1), end_date=date(2026, 12, 31))

        self.assertEqual(session.get.call_count, 4)
        self.assertEqual(series.series_code, "BCB-432")
        self.assertEqual(series.source_origin, "api")
        self.assertEqual(series.start_period, "2008-01-02")
        self.assertEqual(series.end_period, "2020-06-01")
        self.assertEqual(len(series.observations), 4)
        self.assertEqual(series.observations[1].value, 11.25)
        self.assertTrue(series.verify_checksum())

    def test_bcb_client_raises_on_network_error(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.get.side_effect = requests.ConnectionError("DNS resolution failed")
        client = BcbSgsClient(session=session)
        with self.assertRaises(APIRequestError):
            client.fetch_series(get_series_spec("BCB-433"))

    def test_ibge_sidra_client_parses_header_filters_window_and_missing_values(self) -> None:
        sidra_payload = [
            {
                "NC": "Nível Territorial (Código)",
                "V": "Valor",
                "D2C": "Trimestre (Código)",
                "D3C": "Setores e subsetores (Código)",
            },
            {"V": "135.20", "D2C": "200704", "D3C": "90707"},  # Before 2008Q1 -> excluded
            {"V": "138.45", "D2C": "200801", "D3C": "90707"},
            {"V": "142.10", "D2C": "200802", "D3C": "90707"},
            {"V": "...", "D2C": "202604", "D3C": "90707"},     # Missing marker -> None
            {"V": "200.00", "D2C": "202701", "D3C": "90707"},  # After 2026Q4 -> excluded
        ]
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(200, sidra_payload)

        client = IbgeSidraClient(session=session)
        spec = get_series_spec("IBGE-1620-90707")
        series = client.fetch_series(spec, start_date=date(2008, 1, 1), end_date=date(2026, 12, 31))

        self.assertEqual(series.series_code, "IBGE-1620-90707")
        self.assertEqual([obs.period for obs in series.observations], ["2008Q1", "2008Q2", "2026Q4"])
        self.assertEqual(series.observations[0].raw_period, "200801")
        self.assertAlmostEqual(series.observations[0].value, 138.45)
        self.assertIsNone(series.observations[2].value)
        self.assertTrue(series.verify_checksum())


class TestStoreIngestorAndProvider(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.base_path = Path(self.tmpdir.name)
        self.raw_dir = self.base_path / "data" / "raw"
        self.db_path = self.base_path / "data" / "br_dsge.sqlite"
        self.store = RawDataStore(raw_dir=self.raw_dir, db_path=self.db_path)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def _build_mock_clients(self) -> tuple[BcbSgsClient, IbgeSidraClient]:
        bcb_session = MagicMock(spec=requests.Session)
        bcb_session.get.return_value = _mock_response(
            200,
            [{"data": "01/01/2008", "valor": "0.54"}, {"data": "01/02/2008", "valor": "0.49"}],
        )
        ibge_session = MagicMock(spec=requests.Session)
        ibge_session.get.return_value = _mock_response(
            200,
            [
                {"V": "Valor", "D3C": "Trimestre (Código)"},
                {"V": "138.45", "D3C": "200801"},
                {"V": "141.00", "D3C": "200802"},
            ],
        )
        return (
            BcbSgsClient(session=bcb_session, max_window_years=20),
            IbgeSidraClient(session=ibge_session),
        )

    def test_fr01_and_fr02_api_extraction_and_offline_fallback(self) -> None:
        bcb_client, ibge_client = self._build_mock_clients()
        ingestor = RawDataIngestor(
            store=self.store,
            bcb_client=bcb_client,
            ibge_client=ibge_client,
        )

        # FR-01: Extract from API and persist verified JSON + CSV + SQLite metadata
        series_api = ingestor.extract_series("BCB-433")
        self.assertEqual(series_api.source_origin, "api")
        self.assertTrue(self.store.json_snapshot_path("BCB-433").is_file())
        self.assertTrue(self.store.csv_snapshot_path("BCB-433").is_file())

        # Verify SQLite registry & audit log
        snapshots = self.store.list_snapshots()
        self.assertEqual(len(snapshots), 1)
        self.assertEqual(snapshots[0]["series_code"], "BCB-433")

        # FR-02: Simulate API outage -> seamless fallback to verified local cache
        failing_bcb = MagicMock(spec=BcbSgsClient)
        failing_bcb.fetch_series.side_effect = APIRequestError("BCB API down (503)")
        ingestor_fallback = RawDataIngestor(
            store=self.store,
            bcb_client=failing_bcb,
            ibge_client=ibge_client,
        )
        series_cached = ingestor_fallback.extract_series("BCB-433", allow_fallback=True)
        self.assertEqual(series_cached.source_origin, "local_cache")
        self.assertEqual(series_cached.observations, series_api.observations)

        history = self.store.get_ingestion_history(series_code="BCB-433")
        self.assertEqual(history[0]["status"], "fallback_cache")
        self.assertEqual(history[1]["status"], "success_api")

        # When fallback disabled, error must propagate
        with self.assertRaises(APIRequestError):
            ingestor_fallback.extract_series("BCB-433", allow_fallback=False)

    def test_corrupted_snapshot_raises_cache_integrity_error(self) -> None:
        bcb_client, ibge_client = self._build_mock_clients()
        ingestor = RawDataIngestor(
            store=self.store,
            bcb_client=bcb_client,
            ibge_client=ibge_client,
        )
        ingestor.extract_series("BCB-433")

        # Tamper with raw JSON snapshot value without updating checksum
        snap_path = self.store.json_snapshot_path("BCB-433")
        data = json.loads(snap_path.read_text(encoding="utf-8"))
        data["observations"][0]["value"] = 999.99
        snap_path.write_text(json.dumps(data), encoding="utf-8")

        with self.assertRaises(CacheIntegrityError):
            self.store.load_raw_series("BCB-433", verify_integrity=True)

    def test_provider_cache_first_dataset_and_manifest(self) -> None:
        bcb_client, ibge_client = self._build_mock_clients()
        ingestor = RawDataIngestor(
            store=self.store,
            bcb_client=bcb_client,
            ibge_client=ibge_client,
        )
        provider = RawDataProvider(ingestor=ingestor)

        # First call fetches from API and caches
        df_first = provider.get_dataframe("IBGE-1620-90707")
        self.assertEqual(len(df_first), 2)
        self.assertEqual(df_first["source_origin"].iloc[0], "api")

        # Second call uses cache without hitting API again
        ibge_client.session.get.reset_mock()
        df_second = provider.get_dataframe("IBGE-1620-90707")
        ibge_client.session.get.assert_not_called()
        self.assertEqual(df_second["source_origin"].iloc[0], "local_cache")

        # Sync a subset and test dataset + manifest export + offline readiness
        report = provider.sync_all(series_codes=["BCB-432", "IBGE-1620-90707"])
        self.assertTrue(report.all_succeeded)

        dataset = provider.get_dataset(series_codes=["BCB-432", "IBGE-1620-90707"])
        self.assertEqual(set(dataset.keys()), {"BCB-432", "IBGE-1620-90707"})

        manifest_path = self.raw_dir / "manifest.json"
        manifest = provider.export_manifest(manifest_path)
        self.assertEqual(manifest["snapshot_count"], 2)
        self.assertTrue(manifest_path.is_file())

        verified = provider.require_offline_ready(["BCB-432", "IBGE-1620-90707"])
        self.assertEqual(verified, ["BCB-432", "IBGE-1620-90707"])

        with self.assertRaises(CacheNotFoundError):
            provider.require_offline_ready(["BCB-5793"])

    def test_cli_list_catalog_and_offline_mode(self) -> None:
        self.assertEqual(cli_main(["--list-catalog"]), 0)

        # Populate one snapshot, then verify CLI --offline succeeds for it and fails for missing
        bcb_client, ibge_client = self._build_mock_clients()
        ingestor = RawDataIngestor(
            store=self.store,
            bcb_client=bcb_client,
            ibge_client=ibge_client,
        )
        ingestor.extract_series("BCB-432")

        rc_ok = cli_main(
            [
                "--series",
                "BCB-432",
                "--offline",
                "--raw-dir",
                str(self.raw_dir),
                "--db-path",
                str(self.db_path),
            ]
        )
        self.assertEqual(rc_ok, 0)

        rc_missing = cli_main(
            [
                "--series",
                "BCB-5793",
                "--offline",
                "--raw-dir",
                str(self.raw_dir),
                "--db-path",
                str(self.db_path),
            ]
        )
        self.assertEqual(rc_missing, 1)


if __name__ == "__main__":
    unittest.main()
