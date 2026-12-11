Changed:

- **The UI coverage matrix's row counts are computed, not stored (#2092).** `docs/gui/coverage-matrix.md` no longer carries a `Rows: <n> operations, ...` line: `make gui-coverage-counts` prints the counts by status from its Operations table, and fails when a stored `Rows:` line comes back; `make lint-gates` runs it.
