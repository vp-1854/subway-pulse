from __future__ import annotations

import argparse
import csv
from pathlib import Path

from processing.transforms import (
    MODERATE_THRESHOLD,
    SEVERE_THRESHOLD,
    compute_congestion_score,
    compute_demand_intensity,
    compute_service_deficit,
    classify_alert_level,
)


def backtest_events(events_csv: Path) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    with events_csv.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            service_deficit = compute_service_deficit(row["avg_arrival_delay_secs"])
            demand_intensity = compute_demand_intensity(row["avg_entries"], row["max_hourly_entries"])
            score = compute_congestion_score(service_deficit, demand_intensity)
            alert = classify_alert_level(score)
            rows.append(
                {
                    **row,
                    "service_deficit": round(service_deficit, 4),
                    "demand_intensity": round(demand_intensity, 4),
                    "congestion_score": round(score, 4),
                    "alert_level": alert,
                    "passes_expected": not row.get("expected_level") or alert == row.get("expected_level"),
                }
            )
    return rows


# Steady-state sanity limits for the share of scored station windows at each alert level.
MAX_STEADY_SEVERE_SHARE = 0.05
MAX_STEADY_ALERT_SHARE = 0.25


def summarize_scores(
    scores,
    moderate: float = MODERATE_THRESHOLD,
    severe: float = SEVERE_THRESHOLD,
) -> dict[str, object]:
    """Describe the distribution of live congestion scores against the alert thresholds.

    scores is any iterable of numbers; None and NaN (stations without a baseline) are skipped.
    Returns counts, shares and percentiles plus a list of plain-language findings.
    """
    values = sorted(float(v) for v in scores if v is not None and v == v)
    n = len(values)
    if n == 0:
        return {"count": 0, "findings": ["No scored rows found, so the thresholds cannot be checked."]}

    def pct(q: float) -> float:
        return values[min(n - 1, int(round(q * (n - 1))))]

    severe_n = sum(1 for v in values if v >= severe)
    moderate_n = sum(1 for v in values if moderate <= v < severe)
    summary: dict[str, object] = {
        "count": n,
        "normal_share": (n - severe_n - moderate_n) / n,
        "moderate_share": moderate_n / n,
        "severe_share": severe_n / n,
        "p50": pct(0.50),
        "p90": pct(0.90),
        "p95": pct(0.95),
        "p99": pct(0.99),
        "max": values[-1],
    }
    findings = []
    if summary["severe_share"] > MAX_STEADY_SEVERE_SHARE:
        findings.append(
            f"{summary['severe_share']:.1%} of windows are SEVERE. If this sample is normal service, "
            f"SEVERE_THRESHOLD ({severe}) is probably too low."
        )
    if summary["moderate_share"] + summary["severe_share"] > MAX_STEADY_ALERT_SHARE:
        findings.append(
            f"{summary['moderate_share'] + summary['severe_share']:.1%} of windows are MODERATE or SEVERE. "
            f"If this sample is normal service, MODERATE_THRESHOLD ({moderate}) is probably too low."
        )
    if severe_n == 0 and moderate_n == 0:
        findings.append(
            f"No window reached MODERATE ({moderate}); the highest score is {values[-1]:.3f}. "
            "That is expected in steady state, but confirm with a run that includes a real disruption."
        )
    if not findings:
        findings.append("Alert shares are in a plausible range for the sample.")
    summary["findings"] = findings
    return summary


def load_scores(path: Path) -> list[float | None]:
    """Read congestion_score from a parquet file or folder (for example data/debug/lambda_merge) or a CSV."""
    import pandas as pd

    frame = pd.read_csv(path) if path.suffix.lower() == ".csv" else pd.read_parquet(path)
    return frame["congestion_score"].tolist()


def render_distribution(summary: dict[str, object]) -> str:
    lines = ["", "## Live Score Distribution", ""]
    if not summary.get("count"):
        lines.extend(f"- {finding}" for finding in summary["findings"])
        return "\n".join(lines) + "\n"
    lines.extend(
        [
            f"Scored windows: {summary['count']:,}",
            "",
            "| Normal | Moderate | Severe | p50 | p90 | p95 | p99 | Max |",
            "|---:|---:|---:|---:|---:|---:|---:|---:|",
            "| {normal_share:.1%} | {moderate_share:.1%} | {severe_share:.1%} | {p50:.3f} | {p90:.3f} | {p95:.3f} | {p99:.3f} | {max:.3f} |".format(**summary),
            "",
        ]
    )
    lines.extend(f"- {finding}" for finding in summary["findings"])
    return "\n".join(lines) + "\n"


def render_markdown(rows: list[dict[str, object]]) -> str:
    lines = [
        "# Phase 2 Validation",
        "",
        "## Threshold Back-Test",
        "",
        "| Event | Station | Delay Secs | Demand | Score | Alert | Expected | Pass |",
        "|---|---|---:|---:|---:|---|---|---|",
    ]
    for row in rows:
        lines.append(
            "| {event} | {station} | {delay} | {demand} | {score} | {alert} | {expected} | {passed} |".format(
                event=row.get("event_name", ""),
                station=row.get("station_complex_id", ""),
                delay=row.get("avg_arrival_delay_secs", ""),
                demand=row.get("demand_intensity", ""),
                score=row.get("congestion_score", ""),
                alert=row.get("alert_level", ""),
                expected=row.get("expected_level", ""),
                passed="yes" if row.get("passes_expected") else "no",
            )
        )
    lines.extend(
        [
            "",
            "Final threshold changes should be made in `processing/transforms.py`, which is imported by `lambda_merge.py`.",
        ]
    )
    return "\n".join(lines) + "\n"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Back-test congestion thresholds against documented historical events.")
    parser.add_argument("--events-csv", help="Documented historical events to back-test (CSV).")
    parser.add_argument(
        "--scores-input",
        help="Live scores (parquet file/folder or CSV with a congestion_score column) to check the alert shares.",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Defaults to docs/phase2_validation.md with --events-csv, otherwise docs/score_distribution.md.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if not args.events_csv and not args.scores_input:
        raise SystemExit("Pass --events-csv, --scores-input or both.")
    parts = []
    if args.events_csv:
        parts.append(render_markdown(backtest_events(Path(args.events_csv))))
    if args.scores_input:
        summary = summarize_scores(load_scores(Path(args.scores_input)))
        parts.append(render_distribution(summary))
        for finding in summary["findings"]:
            print(finding)
    default_output = "docs/phase2_validation.md" if args.events_csv else "docs/score_distribution.md"
    output = Path(args.output or default_output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text("".join(parts), encoding="utf-8")
    print(f"wrote {output}")


if __name__ == "__main__":
    main()

