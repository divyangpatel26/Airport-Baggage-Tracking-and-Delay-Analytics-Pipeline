# Airport Baggage Tracking & Delay Analytics

A junior data engineer portfolio project using Python, PySpark, AWS S3, Databricks, Delta Lake, Unity Catalog, SQL and Git. It simulates closed daily baggage batches, not real airport or passenger data.

## Architecture

![Architecture](docs/diagram.png)

- **Landing:** four source datasets on private AWS S3.
- **Bronze:** CSV snapshots and incremental JSON scan ingestion with Auto Loader.
- **Silver:** types, reference joins, validation, deterministic deduplication, quarantine, checkpoint intervals and one row per bag.
- **Gold:** daily, destination airport, airline and ground checkpoint KPIs.
- **Audit:** quarantine plus quality results; critical Silver checks block Gold.
- **Orchestration:** five dependent Databricks job tasks. Dashboard is configured manually.

## Prerequisites

- Python 3.10+ and Git on your Mac.
- AWS CLI v2 with an authorized profile (prefer temporary credentials via IAM Identity Center).
- AWS account, private S3 bucket, permission to create or request an IAM role and external location.
- AWS-backed, Unity Catalog-enabled Databricks workspace with permission to use external S3 locations, create catalog/schemas/volumes/tables, run notebooks and jobs, and use SQL warehouse. Free Edition may not support this integration; confirm eligibility before provisioning.
- Supported Databricks compute with Auto Loader, volumes and AvailableNow; serverless notebook jobs or compatible classic compute. Bundle example assumes serverless; configure a job cluster if required.
- Modern Databricks CLI for optional deployment. No credentials belong in this repository.
- Set billing alerts, use small compute and keep job schedule paused while developing.

## 1. Local setup

Unzip, open Terminal and run:

```bash
cd airport-baggage-pipeline
python3 -m venv .venv
source .venv/bin/activate
python -m unittest discover -s tests -v
python -m compileall -q data_generator notebooks tests
bash -n scripts/upload_data.sh
```

No third-party Python dependencies are needed for the generator or its tests. PySpark is provided by Databricks. Python syntax checks are not a substitute for executing Spark notebooks.

## 2. Generate source files

Start with a clean fixture:

```bash
python data_generator/generate_data.py --days 1 --flights 5 --bags 10 --defect-rate 0 --output smoke_data
```

Then produce the full dataset in a separate directory:

```bash
python data_generator/generate_data.py
```

Expected: 10 airports, 1,000 flight instances, 200,000 bags, exactly 1,000,000 raw scan rows across 20 days (50,000 per day). Default start date is 2026-11-01, default random seed is 42. The generator refuses a nonempty output directory, preventing accidental batch replacement. Defects replace scan rows rather than add them; 3% is the probability of introducing a defect, not necessarily the observed quarantine rate. Duplicate defects can replace checkpoints; missing delivery is an observation rather than proof of lost luggage. The random ground intervals and airport-specific delay probabilities are synthetic.

```text
generated_data/
  airports/airports.csv
  flights/ingest_date=2026-11-01/flights.csv
  baggage/ingest_date=2026-11-01/baggage.csv
  scan_events/ingest_date=2026-11-01/events.json
  ... additional daily partitions
```

See [data model](docs/data_model.md) for all fields and metric definitions. Timestamps are simulated UTC.

## 3. AWS configuration

1. Create a general-purpose S3 bucket with a unique name, same region as Databricks if possible. Keep block public access enabled and encryption enabled.
2. Configure an authorized local AWS CLI profile (if using IAM Identity Center: `aws configure sso`, then `aws sso login --profile baggage-dev`).
3. Verify and upload first day:

```bash
export AWS_PROFILE=baggage-dev
export BUCKET=YOUR-UNIQUE-BUCKET
aws sts get-caller-identity
bash scripts/upload_data.sh 2026-11-01
aws s3 ls "s3://$BUCKET/landing/" --recursive
```

Only upload new, immutable files. Do not reuse a landing prefix for a different generator configuration; identifiers and checkpoints are not designed for that. Keep job execution paused until all files for a batch finish uploading. The upload script does not provision infrastructure or enforce immutability on S3; the operator is responsible.

4. In Databricks Catalog, create an external location for `s3://YOUR-UNIQUE-BUCKET/landing/` using the automated AWS setup where available. Use a dedicated role with read-only access to the landing prefix. Ask your administrator to grant the necessary external location privileges.
5. Verify the role and storage credential; do not put secrets in notebooks or use public bucket access.

Official instructions: https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3

## 4. Databricks setup

Import the six .py files under notebooks as Databricks source notebooks (or use a Git folder). Attach supported compute.
Run 00_setup manually with:

- catalog: baggage_dev (or another authorized, isolated project catalog)
- landing_s3: s3://YOUR-UNIQUE-BUCKET/landing/

The setup creates four schemas and two volumes: bronze.landing (external, read-only source) and audit.pipeline_state (managed, writable checkpoint storage). Managed Delta tables use the catalog's managed storage, not the landing prefix. If you lack CREATE CATALOG, ask an admin for an existing authorized catalog. Ensure the catalog has managed storage configured and the job principal has USE CATALOG, USE SCHEMA, table create/read/write and volume read/write privileges as appropriate.

## 5. Run notebooks in sequence

| Notebook           | Purpose                                                              |
| ------------------ | -------------------------------------------------------------------- |
| 01_bronze          | Read reference CSVs, append unseen NDJSON files using Auto Loader    |
| 02_silver          | Validate, quarantine, join, calculate intervals and baggage journeys |
| 02a_silver_quality | Verify and audit Silver; stop on critical failure                    |
| 03_gold            | Aggregate business metrics                                           |
| 04_data_quality    | Reconcile Gold totals and status counts                              |

Set the same catalog widget in each notebook. Bronze should contain 50,000 scans and 10,000 bags after day one. All generated reference rows should remain valid. Audit quarantine plus clean scans must equal raw scans.

For a new daily batch, upload it completely before running the job. A batch is treated as closed, so absent delivery is classified immediately; production systems need an event-time cutoff and late-arriving data handling. The initial Bronze ingestion is incremental; reference tables, Silver and Gold are rebuilt from accumulated inputs. Business table results are rerunnable but audit entries intentionally append. Gold is not transactionally published as a group; a failed job may leave partially refreshed tables. Do not refresh the dashboard until validation passes.

## 6. Demonstrate incremental ingestion

1. Run all notebooks for day 1: expect 50,000 raw scans.
2. Rerun without new files: expect 50,000 again.
3. Upload day 2 and rerun: expect 100,000 raw scans.
4. Repeat without new files: expect 100,000.
5. Upload the remaining 18 days and execute the job:

```bash
for DAY in $(seq 3 20); do
  bash scripts/upload_data.sh "$(printf '2026-11-%02d' "$DAY")"
done
```

Expect 1,000,000 raw scans and 200,000 Silver baggage journeys. Silver scan count is lower due to rejected rows. Check the audit tables. Do not delete Auto Loader checkpoints or modify already ingested files. To replay from scratch, provision a new isolated catalog/checkpoint and source prefix rather than deleting live data.

## 7. Orchestrate and deploy

Use either the Databricks Jobs UI or the bundle, not two simultaneous jobs on the same tables/checkpoint.

UI: create a job, add notebook tasks in the order listed above, set max concurrent runs to 1 and configure failure notifications. Keep daily schedule paused until ready. Optionally refresh the dashboard only after final quality passes.

Bundle:

```bash
databricks auth login --host https://YOUR-WORKSPACE-URL --profile databricks_dev_profile
databricks bundle validate -t dev --profile databricks_dev_profile
databricks bundle deploy -t dev --profile databricks_dev_profile
databricks bundle run -t dev --profile databricks_dev_profile baggage_pipeline
```

For a custom catalog add `--var catalog=YOUR_CATALOG` consistently to validate/deploy/run. Development mode, sample schedule (06:00 IST, paused), max concurrent runs one. Setup notebook is deliberately excluded from job tasks. If serverless is unavailable, configure compatible job compute before deploying. CLI validation/deployment requires your authenticated workspace and has not been executed here.

See https://docs.databricks.com/aws/en/dev-tools/bundles/jobs-tutorial

## 8. SQL dashboard

Use the SQL queries in sql/analytics.sql. Create an AI/BI dashboard with a supported SQL warehouse:

- KPI cards: all bags, on-time, delayed, missing.
- Daily volume line chart using service_date.
- Airport and airline bar charts (weighted rates).
- Ground checkpoint duration by airport.
- Exception and quarantine tables.
- Date filter on relevant datasets.

Replace the default catalog name in SQL if necessary. Capture actual dashboard and job screenshots for your portfolio; no mock results are represented as measured results.

## 9. Test and debug

Local automated tests check exact small-fixture counts, relationship integrity, checkpoint ordering, reproducibility, defect injection, invalid arguments and safe output-directory handling. CI runs those tests, Python compile and Bash syntax checks. See docs/testing.md for cloud acceptance tests and troubleshooting. No AWS credentials or Databricks workspace were supplied to the creator, so Auto Loader, Unity Catalog, Spark computations, bundle validation, Jobs and dashboard remain cloud acceptance tests, not verified executions.

## 10. Publish to GitHub

```bash
git init
git add .
git commit -m "Build airport baggage analytics pipeline"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/airport-baggage-pipeline.git
git push -u origin main
```

Create the GitHub repository first. GitHub Actions runs local validation on main/dev pushes and main PRs. It does not deploy or authenticate. Do not commit generated data or credentials. Add screenshots and measured performance results after execution.

## Design limits and next steps

- Fixed reference datasets generated from trusted sources; malformed reference rows are filtered and not individually quarantined.
- Exact scan deduplication by event ID; conflicting valid IDs resolve by earliest ingestion and deterministic ordering, not a business correction protocol.
- No actual flight status feed, transfers, passenger identifiers or loss confirmation.
- Benchmark broadcast joins and OPTIMIZE using actual query profile metrics before claiming improvements. Incremental Silver MERGE, late events and automated upstream scheduling are optional next steps, not required for version one.
- Keep S3 private, stop unused compute/warehouse, pause jobs and use AWS Budget alerts. Alerts do not cap spending. Preserve results before manually removing resources you own.

## Portfolio summary (after successful cloud verification)

Built an end-to-end cloud ETL pipeline processing one million synthetic scan events using PySpark, AWS S3, Databricks and Delta Lake; implemented incremental ingestion, Medallion transformations, quarantine, quality checks, orchestration and SQL analytics.
