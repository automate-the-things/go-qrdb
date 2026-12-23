# Capabilities — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb admin capabilities`.

## `qrdb admin capabilities`

Purpose: print the effective feature profile of the connected node.

Arguments: none.

Flags: none of its own. The root flags apply, among them `--server`,
`--transport` (default `unix`), `--timeout` (default `10s`) and `--output`
(`table`, `json`, `yaml`; default `table`).

Output: `json` and `yaml` print the whole report. `table` prints one `FEATURE`,
`ENABLED` row for the mode, the wire version and each feature, then one
`unencryptedAtRest` row per entry and one `activeFeature` row per active gated
feature. The table has no `rag` row; read `rag` from `json` or `yaml`.

Permission: `admin:capabilities`, or a role that grants `users:create` (which
implies it; see the trust boundary in `architecture.md`).

Example:

```bash
qrdb --server https://db.example.com:63002 --ca-file ca.pem \
     --cert-file client.pem --key-file client-key.pem admin capabilities --output json
```

The command is a client command. It does not change build tags, run mode or
configuration.
