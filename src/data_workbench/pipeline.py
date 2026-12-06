from __future__ import annotations

import argparse
import csv
import json
import math
import sqlite3
import statistics
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Self

import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

matplotlib.use("Agg")


@dataclass(frozen=True)
class TelemetryRecord:
    record_id: str
    service: str
    region: str
    latency_ms: float
    error_rate_pct: float
    requests_per_sec: int


@dataclass(frozen=True)
class ServiceStatistics:
    service: str
    sample_count: int
    mean_latency_ms: float
    median_latency_ms: float
    p95_latency_ms: float
    p99_latency_ms: float
    std_dev_latency_ms: float
    mean_error_rate_pct: float
    total_requests_per_sec: int


@dataclass(frozen=True)
class RegionStatistics:
    region: str
    sample_count: int
    service_count: int
    mean_latency_ms: float
    p95_latency_ms: float
    mean_error_rate_pct: float
    total_requests_per_sec: int


class AnalyticsWorkbench:
    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS service_telemetry (
                record_id TEXT PRIMARY KEY,
                service TEXT NOT NULL,
                region TEXT NOT NULL,
                latency_ms REAL NOT NULL,
                error_rate_pct REAL NOT NULL,
                requests_per_sec INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_telemetry_service
                ON service_telemetry(service);
            """
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()

    def ingest_csv(self, csv_path: Path) -> dict[str, int]:
        path = Path(csv_path)
        if not path.is_file():
            raise FileNotFoundError(f"Telemetry CSV file not found: {path}")

        required_columns = {
            "record_id",
            "service",
            "region",
            "latency_ms",
            "error_rate_pct",
            "requests_per_sec",
        }
        valid_rows: list[tuple[str, str, str, float, float, int]] = []
        rejected = 0

        with path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            fieldnames = set(reader.fieldnames or ())
            missing = sorted(required_columns - fieldnames)
            if missing:
                raise ValueError(f"Missing required CSV columns: {', '.join(missing)}")

            for row in reader:
                try:
                    rec = TelemetryRecord(
                        record_id=(row.get("record_id") or "").strip(),
                        service=(row.get("service") or "").strip(),
                        region=(row.get("region") or "").strip(),
                        latency_ms=float(row.get("latency_ms") or ""),
                        error_rate_pct=float(row.get("error_rate_pct") or ""),
                        requests_per_sec=int(row.get("requests_per_sec") or ""),
                    )
                    if (
                        not rec.record_id
                        or not rec.service
                        or not rec.region
                        or not math.isfinite(rec.latency_ms)
                        or rec.latency_ms < 0.0
                        or not (0.0 <= rec.error_rate_pct <= 100.0)
                        or rec.requests_per_sec < 0
                    ):
                        rejected += 1
                        continue
                    valid_rows.append(
                        (
                            rec.record_id,
                            rec.service,
                            rec.region,
                            rec.latency_ms,
                            rec.error_rate_pct,
                            rec.requests_per_sec,
                        )
                    )
                except (ValueError, TypeError):
                    rejected += 1

        if valid_rows:
            with self._conn:
                self._conn.executemany(
                    """
                    INSERT OR REPLACE INTO service_telemetry (
                        record_id, service, region, latency_ms, error_rate_pct, requests_per_sec
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    valid_rows,
                )
        return {"inserted": len(valid_rows), "rejected": rejected}

    def to_dataframe(self) -> pd.DataFrame:
        return pd.read_sql_query(
            "SELECT * FROM service_telemetry ORDER BY record_id ASC",
            self._conn,
        )

    def summarize_by_service(
        self, _df: pd.DataFrame | None = None
    ) -> list[ServiceStatistics]:
        df = _df if _df is not None else self.to_dataframe()
        if df.empty:
            return []

        results: list[ServiceStatistics] = []
        for svc, group in df.groupby("service", sort=True):
            lat = group["latency_ms"].to_numpy(dtype=float)
            err = group["error_rate_pct"].to_numpy(dtype=float)
            rps = int(group["requests_per_sec"].sum())

            std_dev = float(np.std(lat, ddof=0)) if len(lat) > 1 else 0.0
            results.append(
                ServiceStatistics(
                    service=str(svc),
                    sample_count=len(lat),
                    mean_latency_ms=round(float(np.mean(lat)), 2),
                    median_latency_ms=round(float(np.median(lat)), 2),
                    p95_latency_ms=round(float(np.percentile(lat, 95)), 2),
                    p99_latency_ms=round(float(np.percentile(lat, 99)), 2),
                    std_dev_latency_ms=round(std_dev, 2),
                    mean_error_rate_pct=round(float(np.mean(err)), 3),
                    total_requests_per_sec=rps,
                )
            )
        return results

    def summarize_by_region(
        self, _df: pd.DataFrame | None = None
    ) -> list[RegionStatistics]:
        df = _df if _df is not None else self.to_dataframe()
        if df.empty:
            return []

        results: list[RegionStatistics] = []
        for reg, group in df.groupby("region", sort=True):
            lat = group["latency_ms"].to_numpy(dtype=float)
            err = group["error_rate_pct"].to_numpy(dtype=float)
            results.append(
                RegionStatistics(
                    region=str(reg),
                    sample_count=len(lat),
                    service_count=int(group["service"].nunique()),
                    mean_latency_ms=round(float(np.mean(lat)), 2),
                    p95_latency_ms=round(float(np.percentile(lat, 95)), 2),
                    mean_error_rate_pct=round(float(np.mean(err)), 3),
                    total_requests_per_sec=int(group["requests_per_sec"].sum()),
                )
            )
        return results

    def summarize_all(self) -> dict[str, Any]:
        """Compute service and regional statistics from a single table read."""
        df = self.to_dataframe()
        return {
            "services": self.summarize_by_service(_df=df),
            "regions": self.summarize_by_region(_df=df),
        }

    def detect_latency_anomalies(
        self,
        service: str,
        z_threshold: float = 2.0,
    ) -> list[dict[str, Any]]:
        if not math.isfinite(z_threshold) or z_threshold <= 0.0:
            raise ValueError("z_threshold must be positive and finite")
        rows = self._conn.execute(
            """
            SELECT record_id, region, latency_ms
            FROM service_telemetry
            WHERE service = ?
            ORDER BY record_id ASC
            """,
            (service,),
        ).fetchall()

        if len(rows) < 2:
            return []

        latencies = [float(r["latency_ms"]) for r in rows]
        mean = statistics.fmean(latencies)
        std = statistics.pstdev(latencies)
        # Avoid divide-by-zero if all recorded latencies for a service are identical
        if std == 0.0:
            return []

        anomalies: list[dict[str, Any]] = []
        for r in rows:
            val = float(r["latency_ms"])
            z_score = (val - mean) / std
            if abs(z_score) >= z_threshold:
                anomalies.append(
                    {
                        "record_id": r["record_id"],
                        "region": r["region"],
                        "latency_ms": val,
                        "z_score": round(z_score, 2),
                    }
                )
        return anomalies

    def export_latency_chart(self, output_path: Path) -> Path:
        target = Path(output_path)
        if target.exists() and target.is_dir():
            raise ValueError(f"output_path must be a file path, not a directory: {target}")
        summaries = self.summarize_by_service()
        if not summaries:
            raise ValueError("Cannot generate chart from empty dataset")

        services = [s.service for s in summaries]
        medians = [s.median_latency_ms for s in summaries]
        p95s = [s.p95_latency_ms for s in summaries]
        p99s = [s.p99_latency_ms for s in summaries]

        fig, ax = plt.subplots(figsize=(8.6, 4.4), dpi=140)
        try:
            fig.patch.set_facecolor("#0d0f12")
            ax.set_facecolor("#13161b")

            x = np.arange(len(services))
            width = 0.26
            ax.bar(x - width, medians, width, label="Median (p50) ms", color="#38bdf8")
            ax.bar(x, p95s, width, label="Tail (p95) ms", color="#f59e0b")
            ax.bar(x + width, p99s, width, label="Extreme (p99) ms", color="#ef4444")

            ax.set_title("Service Response Latency: Median vs p95 vs p99 (ms)", color="#e5e7eb", pad=12)
            ax.set_ylabel("Latency (ms)", color="#9ca3af")
            ax.set_xticks(x)
            ax.set_xticklabels(services, color="#e5e7eb")
            ax.tick_params(axis="y", colors="#9ca3af")
            for spine in ax.spines.values():
                spine.set_color("#262b35")
            ax.legend(facecolor="#13161b", edgecolor="#262b35", labelcolor="#e5e7eb")

            target.parent.mkdir(parents=True, exist_ok=True)
            fig.tight_layout()
            fig.savefig(target, facecolor=fig.get_facecolor())
            return target
        finally:
            plt.close(fig)


def pearson_correlation(xs: list[float], ys: list[float]) -> float:
    """Computes Pearson correlation coefficient r in [-1.0, 1.0]."""
    if len(xs) != len(ys) or len(xs) < 2:
        raise ValueError("Input series must have identical length >= 2")
    arr_x = np.asarray(xs, dtype=float)
    arr_y = np.asarray(ys, dtype=float)
    if not (np.all(np.isfinite(arr_x)) and np.all(np.isfinite(arr_y))):
        raise ValueError("Input series must contain finite numbers")
    if np.std(arr_x) == 0.0 or np.std(arr_y) == 0.0:
        return 0.0
    corr = float(np.corrcoef(arr_x, arr_y)[0, 1])
    if math.isnan(corr):
        return 0.0
    return round(corr, 4)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Analyse service latency CSV logs and optionally export an SVG comparison chart."
    )
    parser.add_argument("csv_path", type=Path, help="Path to telemetry CSV log")
    parser.add_argument("--chart", type=Path, default=None, help="Optional output SVG/PNG chart path")
    parser.add_argument("--z-threshold", type=float, default=2.0, help="Anomaly z-score threshold")
    args = parser.parse_args(argv)

    try:
        if not math.isfinite(args.z_threshold) or args.z_threshold <= 0.0:
            raise ValueError("z_threshold must be a positive finite number")

        with AnalyticsWorkbench(":memory:") as wb:
            counts = wb.ingest_csv(args.csv_path)
            rollups = wb.summarize_all()
            summaries = rollups["services"]
            regions = rollups["regions"]
            anomalies = {
                s.service: wb.detect_latency_anomalies(s.service, z_threshold=args.z_threshold)
                for s in summaries
            }
            if args.chart is not None and summaries:
                wb.export_latency_chart(args.chart)
            print(
                json.dumps(
                    {
                        "ingestion": counts,
                        "services": [asdict(s) for s in summaries],
                        "regions": [asdict(r) for r in regions],
                        "anomalies": anomalies,
                    },
                    indent=2,
                )
            )
        return 0
    except (FileNotFoundError, ValueError, sqlite3.Error, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
