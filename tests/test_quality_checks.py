"""Tests for the bronze-layer data quality gate."""

import json

import pandas as pd

import quality_checks as dq


def results(df, quarantined=0):
    return {name: ok for name, ok, _ in dq.run_checks(df, quarantined)}


def good_df():
    return pd.DataFrame({"id": [1, 2, 3], "userId": [1, 1, 2], "title": ["a", "b", "c"]})


def test_clean_data_passes_every_check():
    assert all(results(good_df()).values())


def test_duplicate_ids_fail():
    df = pd.DataFrame({"id": [1, 1], "userId": [1, 1], "title": ["a", "b"]})
    assert results(df)["Primary key `id` is unique"] is False


def test_nulls_in_required_columns_fail():
    df = pd.DataFrame({"id": [1, 2], "userId": [1, None], "title": ["a", "b"]})
    assert results(df)["No nulls in required columns"] is False


def test_missing_column_fails_schema_check():
    df = pd.DataFrame({"id": [1], "title": ["a"]})
    assert results(df)["Schema has required columns"] is False


def test_high_quarantine_rate_fails():
    res = results(good_df(), quarantined=3)  # 3 of 6 records = 50%
    assert res[f"Quarantine rate <= {dq.MAX_QUARANTINE_RATE:.0%}"] is False


def test_empty_file_fails_row_count():
    df = pd.DataFrame({"id": [], "userId": [], "title": []})
    assert results(df)[f"Row count >= {dq.MIN_ROWS}"] is False


def test_main_writes_job_summary_and_exit_code(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "data" / "bronze").mkdir(parents=True)
    good_df().to_parquet(tmp_path / "data" / "bronze" / "posts_2026-12-17.parquet", index=False)
    (tmp_path / "loi.json").write_text(json.dumps([]), encoding="utf-8")
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))

    assert dq.main() == 0
    assert "Data quality report: ✅ passed" in summary.read_text(encoding="utf-8")
