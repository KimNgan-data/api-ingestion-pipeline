"""Data quality gate for the bronze layer.

Runs after ingest.py. Checks the newest Parquet file in data/bronze and the
quarantine file loi.json, prints a report, appends it to the GitHub Actions job
summary when available, and exits with code 1 if any check fails so a bad load
never passes silently.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pandas as pd

BRONZE_DIR = Path("data/bronze")
QUARANTINE_FILE = Path("loi.json")
REQUIRED_COLUMNS = ["id", "userId", "title"]
MIN_ROWS = int(os.environ.get("DQ_MIN_ROWS", "1"))
MAX_QUARANTINE_RATE = float(os.environ.get("DQ_MAX_QUARANTINE_RATE", "0.2"))


def latest_parquet(folder: Path = BRONZE_DIR) -> Path:
    files = sorted(folder.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No Parquet files found in {folder}/")
    return files[-1]


def run_checks(df: pd.DataFrame, quarantined: int) -> list[tuple[str, bool, str]]:
    """Return (check name, passed, detail) for every quality rule."""
    total_in = len(df) + quarantined
    rate = quarantined / total_in if total_in else 0.0
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    present = [c for c in REQUIRED_COLUMNS if c in df.columns]
    null_counts = {c: int(df[c].isna().sum()) for c in present}
    duplicate_ids = int(df["id"].duplicated().sum()) if "id" in df.columns else 0

    return [
        ("Schema has required columns", not missing_cols, ", ".join(missing_cols) or "id, userId, title"),
        (f"Row count >= {MIN_ROWS}", len(df) >= MIN_ROWS, f"{len(df)} rows"),
        ("Primary key `id` is unique", duplicate_ids == 0, f"{duplicate_ids} duplicates"),
        ("No nulls in required columns", sum(null_counts.values()) == 0, json.dumps(null_counts)),
        (
            f"Quarantine rate <= {MAX_QUARANTINE_RATE:.0%}",
            rate <= MAX_QUARANTINE_RATE,
            f"{quarantined} of {total_in} records ({rate:.1%})",
        ),
    ]


def render_report(path: Path, df: pd.DataFrame, checks: list[tuple[str, bool, str]]) -> str:
    status = "✅ passed" if all(ok for _, ok, _ in checks) else "❌ failed"
    lines = [
        f"### Data quality report: {status}",
        "",
        f"File: `{path}` · {len(df)} rows · {len(df.columns)} columns",
        "",
        "| Check | Result | Detail |",
        "|---|:-:|---|",
    ]
    lines += [f"| {name} | {'✅' if ok else '❌'} | {detail} |" for name, ok, detail in checks]
    return "\n".join(lines) + "\n"


def main() -> int:
    path = latest_parquet()
    df = pd.read_parquet(path)
    quarantined = 0
    if QUARANTINE_FILE.exists():
        quarantined = len(json.loads(QUARANTINE_FILE.read_text(encoding="utf-8")))

    checks = run_checks(df, quarantined)
    report = render_report(path, df, checks)
    print(report)

    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_file:
        with open(summary_file, "a", encoding="utf-8") as fh:
            fh.write(report)

    return 0 if all(ok for _, ok, _ in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
