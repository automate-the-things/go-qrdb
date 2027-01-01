# Capabilities — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-22
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb admin capabilities`.

## `qrdb admin capabilities`

Purpose: print the effective feature profile of the connected node.

Arguments: none.

Flags: all root transport and authentication flags, plus `--output`
(`table`, `json`, `yaml`; default `table`).

Permission: `admin:capabilities`, or a role that grants `users:create` (which
implies it; see the trust boundary in `architecture.md`).

Example:

```bash
qrdb --server https://db.example.com:63002 admin capabilities --output json
```

The command is a client command. It does not change build tags, run mode or
configuration.
