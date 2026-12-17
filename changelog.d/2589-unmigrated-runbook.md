Fixed:

- **The pre-catalog data directory section states the refusal, without a runbook (#2589).** The databases user guide says a node refuses a data directory written before the catalog and names each `meta.json` it found, that the data is left untouched, and that the two ways forward are to export with the build that wrote it or to start the new build on an empty data directory.
