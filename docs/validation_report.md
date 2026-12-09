# Validation report

Verified in the repository preparation environment (Python 3.12):
- Python compilation: all generator, notebooks and test source files passed.
- Three unittest tests passed (counts, referential integrity, chronological ordering, reproducibility, defects, invalid arguments and protection against output overwrite).
- Upload Bash script syntax passed.
- Bundle job YAML parsed successfully; task dependencies and paths inspected.
- Full default generation completed: 10 airport rows, 1,000 flight rows, 200,000 bag rows, 20 scan files with 50,000 records each, exactly 1,000,000 scan rows (counts independently checked from files).

Not executed: PySpark transformations, Delta Lake, Auto Loader, live AWS upload, Unity Catalog, authenticated CLI bundle validation/deployment, Jobs and dashboard. PySpark was not installed and the package source did not offer the requested installation; no cloud credentials were available. Use docs/testing.md for the remaining acceptance tests.

Generated files are intentionally excluded from the ZIP (about 152 MB locally); regenerate them with the included script.
