Fixed:

- **An embedded clustered node's feature gate logs to the node's logger (#2984).** With `node.WithLogger`, the messages about a held-up upgrade or a refused replica go to that logger. They went to `slog.Default()`.
- **`qrdb kv` help names every read level (#2984).** The `--consistency` help of `kv get`, `kv list`, `kv exists` and `kv range` now also names `follower_read`, and `stale` as the alias of `eventual`.
