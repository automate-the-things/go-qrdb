# Plugin contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Scope

What a plugin and its host agree on, tied to no language. SPEC row `plugin-contract`; the order of the work is in [plans/2779.md](../plans/2779.md). Only what this document describes is built.

## The manifest

A plugin describes itself in `plugin.yaml`. The schema is [plugin.schema.json](../../sdk/go/plugin/manifest/plugin.schema.json), a JSON Schema (draft 2020-12) shipped in the `sdk/go` module; it documents every field.

```yaml
apiVersion: plugin.v1
id: com.example.invoices
version: 1.4.0
contract: ">=1.0.0 <2.0.0"
kinds: [in-process, sandboxed]
buildTags: [plugin_invoices]
services:
  - name: com.example.invoices.v1.InvoiceService
    descriptorSet: proto/invoices.binpb
permissions: ["invoices:issue"]
requires:
  - plugin: xkms.signer
    version: ">=2.0.0"
    optional: true
```

- The document is closed: an unknown field, a repeated key or a second YAML document is refused. Another `apiVersion` is reported as such, before any field is looked at.
- The id is `<project>.<name>` for our own plugins (`qrdb`, `quicbaas`, `xkms`, `trusted_platform`) and a reversed domain plus a name for everybody else. No id starts with `ext`, `plugin`, `google` or `grpc`.
- A service's proto package is `<id>.v1` or `ext.<id>.v1`.
- No field claims a publisher. An id says what a plugin calls itself, and proves nothing about who made it.
- A version range compares by SemVer precedence: `2.0.0-alpha` is inside `<2.0.0`. Write `<2.0.0-0` to leave it out.

In Go, `manifest.Parse` and `manifest.Validate` (`sdk/go/plugin/manifest`) apply the schema and the rules between fields. A manifest of another `apiVersion` is a `*manifest.APIVersionError`; every other problem with a field is a `*manifest.FieldError` naming it, and all of them are reported at once.
