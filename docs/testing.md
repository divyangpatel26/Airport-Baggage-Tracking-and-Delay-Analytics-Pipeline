# Validation checklist

## Local
Run from root: `python -m unittest discover -s tests -v`, `python -m compileall -q data_generator notebooks tests`, `bash -n scripts/upload_data.sh`.

## Cloud acceptance tests (not executed by repository creator)
| Test | Expected |
|---|---|
| Day 1 | 50,000 Bronze scans; 10,000 journeys |
| Rerun day 1 | Same Bronze scan count |
| Day 2 increment | 100,000 scans, 20,000 journeys |
| Full load | 1 million raw scans, 200,000 journeys |
| Bad event types, IDs, timestamps, airport | Quarantine with error_reason |
| Exact duplicate event | One valid retained, extra duplicates quarantined |
| No valid delivery | MISSING_DELIVERY |
| Arrival + 30 minutes | ON_TIME |
| Arrival + 31 minutes | DELAYED |
| Reconciliation | Clean scan count + quarantine count = Bronze |
| Gold totals | Status counts sum to total; all three rollups match journeys |
| Critical failure | Subsequent job task does not run |

For controlled bad-record testing, use a separately provisioned test catalog, prefix and checkpoint; never edit already landed objects. Test a clean fixture using defect-rate 0, then a separate defective fixture.

## Troubleshooting
- S3 AccessDenied: verify external location path, role, trust policy and Unity Catalog grants.
- Catalog not found: run setup or ask admin; use same catalog in jobs and SQL.
- Auto Loader not found: use eligible Databricks compute, not local Spark.
- Count unexpected: verify source prefix, same checkpoint, upload succeeded and no overlapping jobs.
- Schema conflict: inspect Bronze tables and reserved metadata columns; use fresh isolated catalog for incompatible schema changes.
- Bundle host error: verify CLI OAuth profile and workspace; configure job compute if serverless unavailable.
- Slow runtime: check query history/query profile or Spark UI (where available); inspect plan, file sizes and shuffle. Avoid premature optimization.
