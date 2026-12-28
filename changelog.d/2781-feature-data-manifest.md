Added:

- **Each build-time data feature has a name in the feature gate (#2781).** A
  build with `qrdb_ts`, `qrdb_vector`, `qrdb_vlog` or `qrdb_sql` supports
  `timeseries-data`, `vector-data`, `vlog-data` or `sql-data`; a build without
  the tag does not. A data directory whose activation ledger records one of
  them is refused by a build without the tag, with an error that names the
  feature and the tag to build with. An API client reads the feature name from
  the refusal's `FEATURE_UNSUPPORTED` reason.
