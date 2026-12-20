Changed:

- **Pre-catalog data directories are refused and must be recreated (#2017).**
  A node on v0.58.2 or later refuses to start on a data directory written
  before the database catalog (v0.51 through v0.58.1) with
  `UnmigratedDatabasesError`; no data is migrated before v1 and the catalog
  adopts nothing. The databases user guide now gives the operator's steps:
  export the data with the old release, stop the node, remove the listed
  database directories, start the new release, recreate the databases and
  load the data.
