# API Ingestion Pipeline

[![CI](https://github.com/KimNgan-data/api-ingestion-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/KimNgan-data/api-ingestion-pipeline/actions/workflows/ci.yml)
[![Daily ingestion](https://github.com/KimNgan-data/api-ingestion-pipeline/actions/workflows/pipeline.yml/badge.svg)](https://github.com/KimNgan-data/api-ingestion-pipeline/actions/workflows/pipeline.yml)
![Python](https://img.shields.io/badge/python-3.10%20%7C%203.12-3776AB?logo=python&logoColor=white)
![pandas](https://img.shields.io/badge/pandas-150458?logo=pandas&logoColor=white)
![Parquet](https://img.shields.io/badge/storage-Parquet-50ABF1)

A small, production-style batch pipeline that extracts data from a public REST API, validates and cleans it,
and loads it into a **bronze layer** as daily Parquet files. It runs **every day on GitHub Actions** and every
run has to pass a **data quality gate**.

## 🏗️ Architecture

```mermaid
flowchart LR
    A[JSONPlaceholder API<br/>/posts] -->|paginated GET<br/>retry + backoff| B[Extract]
    B --> C{Validate}
    C -->|missing required fields| Q[(loi.json<br/>quarantine)]
    C -->|valid records| D[Clean<br/>dedupe + normalise]
    D --> E[(data/bronze/<br/>posts_YYYY-MM-DD.parquet)]
    E --> F{Data quality gate}
    F -->|pass| G[Artifact + run report]
    F -->|fail| H[Run fails and alerts]
```

| Stage | Function | What it does |
|---|---|---|
| Extract | `goi_api`, `lay_tat_ca` | Paginated requests with a 10 s timeout and up to 3 attempts. Exponential backoff (1 s, 2 s) on network errors and `429 / 5xx`. Fails fast on other `4xx` errors |
| Validate | `tach_hop_le` | Records missing `id`, `userId` or `title` are quarantined to `loi.json` instead of being silently dropped |
| Transform | `lam_sach` | Removes duplicate primary keys and normalises `title` (trimmed, lower-case) |
| Load | `main` | Writes `data/bronze/posts_<date>.parquet`. Re-running on the same day overwrites the file, so loads are **idempotent** |
| Quality gate | `quality_checks.py` | Checks schema, row count, primary-key uniqueness, nulls and the quarantine rate. Writes a report to the run summary and fails the run if any check fails |

## ⚙️ Engineering practices

- **Resilient extraction** – timeouts, retries with exponential backoff, and no retries on non-transient errors
- **Data contracts** – required fields are enforced, and bad records are quarantined so they can be inspected later
- **Idempotent loads** – one file per day, so re-runs never duplicate data
- **Automated quality gate** – the pipeline fails loudly instead of loading bad data
- **Scheduled orchestration** – runs daily via GitHub Actions (`cron`), with a manual trigger as well
- **CI** – `ruff` lint and `pytest` unit tests on Python 3.10 and 3.12 for every push and pull request
- **Fully tested offline** – the API is mocked in tests, so CI never depends on the network

## 📁 Project structure

```
.
├── src/
│   ├── ingest.py            # extract → validate → clean → load (bronze)
│   └── quality_checks.py    # data quality gate + run report
├── tests/                   # pytest unit tests (API mocked)
├── .github/workflows/
│   ├── ci.yml               # lint + tests on push / PR
│   └── pipeline.yml         # scheduled daily ingestion
├── requirements.txt         # runtime dependencies
├── requirements-dev.txt     # + pytest, ruff
└── pyproject.toml           # pytest & ruff config
```

## 🚀 Getting started

```bash
python -m venv venv && source venv/bin/activate   # Windows: venv\Scripts\activate
pip install -r requirements-dev.txt

python src/ingest.py            # run the pipeline   -> data/bronze/posts_<date>.parquet
python src/quality_checks.py    # run the quality gate
pytest                          # run the unit tests
ruff check .                    # lint
```

Sample data-quality report (also shown on every GitHub Actions run):

| Check | Result | Detail |
|---|:-:|---|
| Schema has required columns | ✅ | id, userId, title |
| Row count >= 1 | ✅ | 100 rows |
| Primary key `id` is unique | ✅ | 0 duplicates |
| No nulls in required columns | ✅ | `{"id": 0, "userId": 0, "title": 0}` |
| Quarantine rate <= 20% | ✅ | 0 of 100 records (0.0%) |

## 🗺️ Roadmap

- [ ] Silver/gold layers: model the bronze Parquet files with **dbt + DuckDB**
- [ ] Incremental loads and partitioning by ingestion date
- [ ] Containerise with **Docker**
- [ ] Orchestrate with **Airflow** or **Prefect**
- [ ] Store data in cloud object storage (S3 / GCS)
