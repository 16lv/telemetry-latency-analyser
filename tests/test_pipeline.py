from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from data_workbench.pipeline import AnalyticsWorkbench, main, pearson_correlation


def test_csv_ingestion_pandas_summary_and_chart_export(
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "telemetry.csv"
    csv_path.write_text(
        "record_id,service,region,latency_ms,error_rate_pct,requests_per_sec\n"
        "r1,checkout-api,eu-west-1,24.0,0.1,420\n"
        "r2,checkout-api,eu-west-1,26.0,0.1,450\n"
        "r3,checkout-api,eu-west-2,25.0,0.2,410\n"
        "r4,checkout-api,eu-west-2,24.5,0.1,430\n"
        "r5,checkout-api,us-east-1,25.5,0.1,440\n"
        "r6,checkout-api,us-east-1,185.0,2.4,610\n"
        "r7,search-service,eu-west-1,14.2,0.05,890\n"
        "r8,search-service,eu-west-2,15.8,0.05,910\n"
        "bad1,checkout-api,eu-west-1,-10.0,0.1,100\n"
        "bad2,checkout-api,eu-west-1,20.0,150.0,100\n",
        encoding="utf-8",
    )

    with AnalyticsWorkbench(":memory:") as wb:
        counts = wb.ingest_csv(csv_path)
        assert counts["inserted"] == 8
        assert counts["rejected"] == 2

        df = wb.to_dataframe()
        assert len(df) == 8

        summaries = wb.summarize_by_service()
        assert len(summaries) == 2
        checkout = next(s for s in summaries if s.service == "checkout-api")
        assert checkout.sample_count == 6
        assert checkout.median_latency_ms == 25.25
        assert checkout.p99_latency_ms >= checkout.p95_latency_ms
        assert checkout.total_requests_per_sec == 2760

        anomalies = wb.detect_latency_anomalies("checkout-api", z_threshold=2.0)
        assert len(anomalies) == 1
        assert anomalies[0]["record_id"] == "r6"

        chart_file = tmp_path / "latency_chart.svg"
        wb.export_latency_chart(chart_file)
        assert chart_file.exists()
        assert chart_file.stat().st_size > 1000


def test_pearson_correlation_matches_linear_relationship() -> None:
    rps = [100.0, 200.0, 300.0, 400.0, 500.0]
    latency = [12.0, 24.0, 36.0, 48.0, 60.0]
    assert pearson_correlation(rps, latency) == 1.0
    assert pearson_correlation([10.0, 10.0, 10.0], [1.0, 2.0, 3.0]) == 0.0


def test_ingest_validates_file_and_required_columns(tmp_path: pytest.TempPathFactory) -> None:
    bad_csv = tmp_path / "missing_cols.csv"
    bad_csv.write_text("record_id,service\nr1,checkout-api\n", encoding="utf-8")

    with AnalyticsWorkbench(":memory:") as wb:
        try:
            wb.ingest_csv(bad_csv)
            raise AssertionError("Expected ValueError for missing columns")
        except ValueError as exc:
            assert "Missing required CSV columns" in str(exc)


def test_edge_cases_and_cli_execution(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    flat_csv = tmp_path / "flat.csv"
    flat_csv.write_text(
        "record_id,service,region,latency_ms,error_rate_pct,requests_per_sec\n"
        "f1,auth-api,eu-west-1,20.0,0.0,100\n"
        "f2,auth-api,eu-west-2,20.0,0.0,100\n",
        encoding="utf-8",
    )

    chart_out = tmp_path / "flat_chart.svg"
    assert main([str(flat_csv), "--chart", str(chart_out)]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["anomalies"]["auth-api"] == []
    assert chart_out.exists()

    with AnalyticsWorkbench(":memory:") as wb:
        with pytest.raises(ValueError, match="empty dataset"):
            wb.export_latency_chart(tmp_path / "empty.svg")
        with pytest.raises(ValueError, match="z_threshold must be positive"):
            wb.detect_latency_anomalies("auth-api", z_threshold=0.0)

    with pytest.raises(ValueError, match="finite numbers"):
        pearson_correlation([1.0, math.nan], [2.0, 3.0])


def test_cli_returns_exit_code_2_for_missing_csv_or_invalid_threshold(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main([str(tmp_path / "missing.csv")]) == 2
    assert "error:" in capsys.readouterr().err

    csv_path = tmp_path / "valid.csv"
    csv_path.write_text(
        "record_id,service,region,latency_ms,error_rate_pct,requests_per_sec\n"
        "f1,api,eu,12.0,0.0,10\n",
        encoding="utf-8",
    )
    assert main([str(csv_path), "--z-threshold", "0"]) == 2
    assert "error:" in capsys.readouterr().err


def test_region_statistics_rollup_aggregates_throughput_and_tail_latency(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    csv_path = tmp_path / "regions.csv"
    csv_path.write_text(
        "record_id,service,region,latency_ms,error_rate_pct,requests_per_sec\n"
        "r1,api,eu-west-1,10.0,0.0,300\n"
        "r2,worker,eu-west-1,50.0,1.0,200\n"
        "r3,api,us-east-1,90.0,0.5,400\n",
        encoding="utf-8",
    )

    assert main([str(csv_path)]) == 0
    payload = json.loads(capsys.readouterr().out)
    regions = {r["region"]: r for r in payload["regions"]}
    assert regions["eu-west-1"]["service_count"] == 2
    assert regions["eu-west-1"]["total_requests_per_sec"] == 500
    assert regions["us-east-1"]["mean_latency_ms"] == 90.0


def test_detect_anomalies_rejects_nan_and_summarize_all_uses_single_read(
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "rollup.csv"
    csv_path.write_text(
        "record_id,service,region,latency_ms,error_rate_pct,requests_per_sec\n"
        "s1,edge,eu-west-2,15.0,0.2,100\n"
        "s2,edge,eu-west-2,25.0,0.4,150\n",
        encoding="utf-8",
    )
    with AnalyticsWorkbench(":memory:") as wb:
        wb.ingest_csv(csv_path)
        combined = wb.summarize_all()
        assert len(combined["services"]) == 1
        assert len(combined["regions"]) == 1
        assert combined["services"][0].sample_count == 2
        with pytest.raises(ValueError, match="positive and finite"):
            wb.detect_latency_anomalies("edge", z_threshold=float("nan"))
