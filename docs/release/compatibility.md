# Release — Compatibility policy

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27

<!--
Copyright (c) 2026 Jeremy Hahn
Copyright (c) 2026 Automate The Things, LLC

This file is part of go-qrdb.

go-qrdb is dual-licensed:

1. GNU Affero General Public License v3.0 (AGPL-3.0)
   See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html

2. Commercial License
   Contact licensing@automatethethings.com for commercial licensing options.
-->

What go-qrdb promises its users about change: which surfaces are public, what
a version number says about each, and how a public thing is retired. It is the
compatibility item of the public-release checklist
([readiness.md](readiness.md)). The [policy choices](#policy-choices) at the end
give the reasons.

## Before the production release of version 1

Until the production release of version 1 (`1.0.0`), which the platform's
version 1 ships, nothing below binds: a release candidate may still change any
surface. APIs, wire
messages, CLI flags, configuration keys and on-disk formats change freely; a
replaced thing is deleted outright, with no compatibility shim, alias or
migration path kept for it. Versions are `0.MINOR.PATCH-alpha`: MINOR carries
breaking changes, PATCH does not move the API (the rule stated in
[CHANGELOG.md](../../CHANGELOG.md)).

## From the production release of version 1 on

The version is `MAJOR.MINOR.PATCH` under
[Semantic Versioning 2.0.0](https://semver.org/spec/v2.0.0.html), shared by
the root module and `sdk/go`, which are tagged in lockstep (see
[architecture.md](architecture.md)). The promise starts at the
production release of version 1, `1.0.0`, and holds for every later release of
that MAJOR. A release candidate of version 1 (`1.0.0-rc.N`) may still change or
break a public surface below.

- **PATCH**: fixes only. No public surface below gains, loses or changes
  anything.
- **MINOR**: additive. New surface may appear; existing surface may be
  deprecated, never removed or changed in meaning.
- **MAJOR**: may remove deprecated surface and make any other breaking change
  listed under the release's CHANGELOG entry.

One exception holds within a MAJOR: a security fix may break a public surface,
only when no compatible fix exists. The project owner approves each case, and
the release notes name the break, the reason and what to use instead. An
approved break must be recorded in a list beside this page, with the surface,
the exact change, the release, the reason, what to use instead and the
reference of the approval. A guard accepts exactly that change. Until
its release an entry that matches no difference fails the build; then it stays
in the released part of the list as the record, for the guards that compare
with older releases. The project owner approves each entry, and writing a golden again accepts no break. The list is part of
row `public-surface-stability` (#2205).

When a draft standard a surface follows changes, the new form is added beside
the old one, and both are written and tested until the old one may go.

### Public surfaces

| Surface | What is public | Breaking (MAJOR only) | Not breaking |
|---|---|---|---|
| Go SDK | Exported identifiers of the `github.com/jeremyhahn/go-qrdb/sdk/go` module and its packages, outside `internal/`. | Removing or renaming an exported identifier; changing a signature, a struct field's type, or documented behaviour; adding a method to an interface users implement. | New packages, functions, types, struct fields, options; new methods on interfaces users only consume. |
| Wire | Every message, field, method, path, status and error code of the REST, gRPC, QUIC and Unix-socket transports, and the protocol versions they negotiate. | Removing or renaming a method, path, field or enum value; changing a field's type or meaning; reusing a protobuf field number or name; making an optional field required; changing an error code for an existing condition. | New methods, paths, optional fields, enum values clients must already tolerate as unknown; new error detail beside an unchanged code. |
| CLI | Command names, flags and their arguments, exit codes, and machine-readable output (JSON and other structured formats). | Removing or renaming a command or flag; changing a default; changing an exit code or a structured-output field. | New commands, flags, output fields. Human-readable text and its layout are not public. |
| On-disk formats | The data directory, Raft log and snapshots, backups and exports. | A release that cannot read data written by an earlier release of the same MAJOR. | A new format the previous release cannot read, if it is enabled only after an explicit finalize step (see [choice C](#policy-choices)). |
| Configuration | Configuration file keys, their types and defaults, and the environment variables and flags that set them. | Removing or renaming a key; changing a type, a default, or the meaning of a value. | New keys with a default that keeps earlier behaviour. |

Not public: the root module's Go packages (they back the binaries, not
callers; see [choice F](#policy-choices)), log text, metric names marked
experimental, test helpers, and any surface behind a feature gate that is not
yet on by default.

### Versioned surfaces

Each public surface carries a version, and each has a guard that fails the
build when the surface changes incompatibly. A format guard holds a golden
fixture per version (`testdata/<format>.v<N>.<ext>`): its `_Current` test
fails when the encoder's bytes differ from the current version's fixture, and
its `_Fixtures` test fails when current code can no longer read a fixture of
any version. A changed format bumps its version constant and adds a fixture
with `make format-fixtures`; an existing fixture is never edited. That target
does not write the seed document's fixture: run `TestSeedDocument_Current` with
`QRDB_WRITE_FORMAT_FIXTURES=1` for it.

| Surface | Version | Guard |
|---|---|---|
| `sdk/go` exported API | the module's semantic version | `TestExportedAPI_MatchesGolden` (`sdk/go/internal/apisurface`, golden `exported_api.golden`) |
| Protobuf services | the package version, `qrdb.v1` | `scripts/check-proto-breaking.sh` |
| REST routes | the release's semantic version (some paths start with `/v1/`, others carry no version prefix) | `TestRouteTable_MatchesGolden` (`pkg/api/rest`, golden `route_table.golden`) |
| Node-to-node wire protocol | `capabilities.WireVersion`; per channel: the ALPN identifiers `clusterenroll.ProtocolV1` (`qrdb-enroll/1`) and `keydelivery.ProtocolV1` (`qrdb-keydelivery/1`), the signed forward assertion's `forward.WireVersion` (`qrdb-forward/1`), and the Raft wire version of go-quicraft (see [rolling-upgrades](../rolling-upgrades/engineering.md)) | `capabilities.v1.json`, `capabilities.v2.json`, `capabilities.v3.json` |
| etcd-compatible surface | the etcd v3 API it serves, reported by `Maintenance.Status` as `etcd.ServerVersion` (`3.5.13`) | `TestMaintenanceServer_Status_ServingGroupFields` (`pkg/api/etcd`) pins the reported version; the upstream etcd client (`go.etcd.io/etcd/client/v3`) in the integration suite ([what it covers](../etcd-compatibility/engineering.md#test-strategy)). No upstream etcd or Kubernetes test suite runs yet |
| Seed document | `seed.DocumentVersion` (1) | `TestSeedDocument_Current` and `TestSeedDocument_Fixtures` (`pkg/firstboot/seed`, fixture `seed-document.v1.json`) |

On-disk and replicated record formats, each with its version constant and
its fixtures:

| Format | Version constant | Fixtures |
|---|---|---|
| Backup envelope, manifest and shard | `service.envelopeFormatVersion` | `backup-envelope.v1.json`, `backup-manifest.v1.json`, `backup-shard.v1.bin` |
| Ceremony share envelope | `ceremony.shareEnvelopeVersion` | `share-envelope.v1.json` |
| Credential sealed value | `credentials.sealedMagic` (`QCK1`: the version is the magic's digit) | `credential-sealed-value.v1.bin` |
| DEK keyring and ciphertext | `dek.recordFormat` | `dek-keyring.v2.json`, `dek-ciphertext.v1.bin`, `dek-ciphertext-header.v1.bin` |
| DEK named key and named ciphertext | `dek.recordFormat`, `dek.namedCiphertextFormat` | `dek-named-key.v2.json`, `dek-named-ciphertext.v2.bin` |
| Delegation grant certificate extension | `delegation.Version` | `delegation-grant.v1.der` |
| Encrypted filesystem header | `encfs.headerVersion` | `encfs-header.v1.bin` |
| File store layout and journal | `file.formatVersion` | `file-store.v4.tar`, `file-journal.v1.bin` |
| Numeric index term | `index.NumericEncodingVersion` | `numeric-index-term.v1.bin` |
| Text index term | `index.TextEncodingVersion` | `text-index-term.v1.bin` |
| Object store layout, LSM and journal | `objstore.formatVersion`, `objstore.lsmFormatVersion` | `objstore-layout.v2.tar`, `objstore-lsm.v3.tar`, `objstore-journal.v1.bin` |
| Row-lock record | `rowlock.recordVersion` | `rowlock-record.v1.bin` |
| Seal format sentinel | `seal.CurrentFormatVersion` | `format-sentinel.v1.bin` |
| Seal holder roster | `seal.rosterVersion` | `holder-roster.v1.json` |
| Seal wrapped root key | `seal.wrappedRootKeyVersion` | `wrapped-root-key.v2.json` |
| SQL row | `catalog.rowFormatVersion` | `sql-row.v1.bin`, `sql-row.v2.bin` |
| SQLite VFS metadata | `sqlitevfs.FormatVersion` | `sqlitevfs-meta.v1.bin` |
| Vector checkpoint | `engine.checkpointFormatVersion` | `vector-checkpoint.v1.bin` |
| Vector and vector namespace records | `vector.recordFormatVersion` | `vector-record.v1.bin`, `vector-namespace-record.v1.bin` |
| Verifiable-log checkpoint and signing key | `vlog.FirstKeyVersion` (the key version) | `vlog-checkpoint.v1.txt`, `vlog-signing-key.v1.bin` |

The storage engine's own format (`pebble.FormatMajorVersion`) is upstream's.
go-qrdb pins the version it uses (`FormatMajorVersion` in
`pkg/storage/pebble/config.go`): opening a store raises an older one to the
pin and refuses a newer one with `FormatVersionError`.
`TestVersionedSurfaceListing_NamesEveryFixture`
(`pkg/testutil/formatgolden`) fails when a fixture is checked in without a
line here.

### Deprecation

1. A deprecated thing keeps working, unchanged, for the lifetime of its MAJOR
   (see [choice B](#policy-choices) for the minimum).
2. Deprecation is announced in the release that makes it, under the
   CHANGELOG's `### Deprecated` heading, naming the replacement.
3. The surface itself says so: a `// Deprecated:` comment in Go, the
   `deprecated` option in protobuf, a deprecation marker in the REST API description, a warning on
   stderr for a CLI flag or configuration key, each naming the replacement.
4. Removal happens only in a MAJOR, under `### Removed`, and nothing replaced
   is kept beyond it as a shim or alias.

## Policy choices

| # | Question | Chosen | Rejected | Why |
|---|---|---|---|---|
| A | What version does the first release candidate carry? | `1.0.0-rc.1` | `0.N.0-rc.1`, keeping the 0.x line through the first public release. | Semver gives 0.x no stability promise, so a policy that binds from the first RC needs MAJOR 1. |
| B | How long does a deprecated wire field, method, CLI flag or configuration key live? | Until the next MAJOR, and at least two MINOR releases after the one that deprecates it. | Until the next MAJOR only; a fixed time regardless of version. | Removal is breaking, so it can only be a MAJOR; the two-MINOR floor stops a deprecation landing just before a MAJOR with no warning period. |
| C | Which on-disk data must a release read, and may it be downgraded? | Any data written by any earlier release of the same MAJOR; a format the previous MINOR cannot read is enabled only by an explicit finalize step, so a downgrade by one MINOR works until finalize. | Only data of the previous MINOR, upgrading step by step; any data of the MAJOR with no finalize step. | It lets a cluster roll back a bad upgrade, and it keeps the promise within a MAJOR. |
| D | Which mixed-version clusters are supported during a rolling upgrade? | Adjacent MINOR releases (N and N+1) of one MAJOR, and any PATCH mix. | PATCH mixes only, so a MINOR upgrade takes the cluster down; any two releases of one MAJOR. | It is the industry norm for replicated databases, and testable as a fixed pair in CI. |
| E | Which releases get fixes? | The latest MINOR for the first RC; from the first release with outside users, also security fixes for the previous MINOR for 6 months after its successor. | - | - |
| F | Is any root-module Go package public API? | No: only `sdk/go` is; root packages users must not import move under `internal/` before the first RC. | Every exported root package is public. | It keeps the promise to the surface that is documented and tested as a client, and lets the server change freely. |
| G | Are feature-gated surfaces covered? | No, until the gate is on by default; then from that release. | Yes, from the release that adds them. | A gate exists so the surface can still change. |

## Gaps

- The root module's exported packages that callers must not import are not yet
  under `internal/` (choice F).
- `make release-alpha` and the Release workflow refuse an `-rc.N` version, so a
  release candidate has no tagging path yet.
- The upstream etcd client suites are still missing (row
  etcd-kubernetes-conformance).
