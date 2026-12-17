Changed:

- **The pre-catalog refusal says what the upgrade page says (#2665).** `UnmigratedDatabasesError` no longer tells the operator to recreate databases and remove directories: it says no data is migrated before v1, the node changed nothing in the data directory, and to export the data with the build that wrote it or start this build on an empty data directory.
