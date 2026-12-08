"""JSON and CSV report writers for M6 harness runs."""

from __future__ import annotations

import csv
import json
from dataclasses import asdict, is_dataclass
from pathlib import Path
from typing import Any


def _to_jsonable(obj: Any) -> Any:
    if is_dataclass(obj) and not isinstance(obj, type):
        return _to_jsonable(asdict(obj))
    if isinstance(obj, dict):
        return {str(k): _to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_to_jsonable(v) for v in obj]
    if isinstance(obj, Path):
        return str(obj)
    return obj


def write_reports(
    report_dir: Path,
    *,
    seed: int,
    summary_payload: dict[str, Any],
    outages: list[Any],
) -> tuple[Path, Path, Path]:
    """Write machine-readable JSON full report + CSV outage & summary tables."""
    report_dir.mkdir(parents=True, exist_ok=True)
    json_path = report_dir / f"m6_report_seed_{seed}.json"
    outages_csv_path = report_dir / f"m6_outages_seed_{seed}.csv"
    summary_csv_path = report_dir / f"m6_summary_seed_{seed}.csv"

    clean_summary = _to_jsonable(summary_payload)
    json_path.write_text(json.dumps(clean_summary, indent=2), encoding="utf-8")

    # Outages CSV
    outage_dicts = [_to_jsonable(o) for o in outages]
    if outage_dicts:
        fieldnames = list(outage_dicts[0].keys())
        with outages_csv_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            for row in outage_dicts:
                row_flat = dict(row)
                if isinstance(row_flat.get("replicas_used"), list):
                    row_flat["replicas_used"] = ",".join(row_flat["replicas_used"])
                writer.writerow(row_flat)

    # Top-level key/value summary CSV
    flat_metrics: list[tuple[str, Any]] = [
        ("seed", clean_summary["config"]["seed"]),
        ("events_submitted", clean_summary["workload"]["total_submitted_events"]),
        ("events_unique", clean_summary["workload"]["unique_events_count"]),
        ("events_duplicates", clean_summary["workload"]["duplicate_events_count"]),
        ("orphan_returns", clean_summary["workload"]["orphan_return_count"]),
        ("actual_accepted", clean_summary["ingestion_totals"]["accepted"]),
        ("actual_duplicates", clean_summary["ingestion_totals"]["duplicates"]),
        ("actual_rejected", clean_summary["ingestion_totals"]["rejected"]),
        ("actual_pending_reported", clean_summary["ingestion_totals"]["pending"]),
        ("actual_flagged", clean_summary["ingestion_totals"]["flagged"]),
        ("oracle_sha256", clean_summary["oracle_verification"]["oracle_sha256"]),
        ("actual_sha256", clean_summary["oracle_verification"]["actual_sha256"]),
        ("sha256_match", clean_summary["oracle_verification"]["sha256_match"]),
        ("rebuild1_sha256", clean_summary["rebuild"]["rebuild_1"]["new_sha256"]),
        ("rebuild2_sha256", clean_summary["rebuild"]["rebuild_2"]["new_sha256"]),
        ("rebuild_hashes_match", clean_summary["rebuild"]["hashes_match"]),
        ("read_write_achieved_rps", clean_summary["read_write_load"]["achieved_rps"]),
        ("read_write_p50_ms", clean_summary["read_write_load"]["p50_ms"]),
        ("read_write_p95_ms", clean_summary["read_write_load"]["p95_ms"]),
        ("read_write_max_ms", clean_summary["read_write_load"]["max_ms"]),
        ("read_write_errors", clean_summary["read_write_load"]["error_count"]),
        ("all_passed", clean_summary["all_passed"]),
    ]
    with summary_csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["metric", "value"])
        writer.writerows(flat_metrics)

    return json_path, outages_csv_path, summary_csv_path
