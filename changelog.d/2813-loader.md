Changed:

- **Every configuration key is read from its environment variable (#2813)**: `QRDB_` and the key in upper case with underscores for the dots, such as `QRDB_RAFT_LEASE_READ`, overrides the configuration file for every key; until now a key without a default was ignored there. A value that does not parse is refused and the error names the variable, never the value. Look for `QRDB_` variables that had no effect before the upgrade.
- **All errors of a configuration are reported at once (#2813)**: loading returns one `InvalidConfigError` that lists each unknown key, each value that does not parse and each failed check, where it stopped at the first one before. `Config.Validate` returns the same type; find a single error in it with `errors.As`.
