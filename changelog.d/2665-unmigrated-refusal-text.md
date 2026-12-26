Changed:

- **The pre-catalog refusal says what the upgrade page says (#2665).** `database.UnmigratedDatabasesError` no longer tells the operator to recreate the databases and remove their directories: it says no data is migrated before v1, the node changed nothing in the data directory, and the way on is to export the data with the build that wrote it or to start the new build on an empty data directory. It still gives the record count and the first `meta.json` path.
