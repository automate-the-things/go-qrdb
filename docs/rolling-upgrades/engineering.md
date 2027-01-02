# Rolling Upgrades — Engineering

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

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

A cluster upgrades one node at a time between adjacent releases. This document
states which releases are adjacent, what each node-to-node channel announces
and refuses, and how the cluster feature gate decides when a new behaviour may
be used. It goes with the SPEC row `rolling-upgrades` ([SPEC.md](../SPEC.md)).

This is the folder's only document. The operator's side is in the clustering
folder:

- the upgrade procedure: [clustering/user.md](../clustering/user.md#upgrading-a-cluster);
- `qrdb cluster features withdraw`: [clustering/cli.md](../clustering/cli.md);
- the withdrawal on every transport: [clustering/api.md](../clustering/api.md#cluster-feature-withdrawal);
- the gate's design: [clustering/architecture.md](../clustering/architecture.md#cluster-feature-gate).

There is no configuration key or flag for release checking or the feature gate.
Both are always on for a clustered node.

## Release identity

`release.Version()` (`pkg/release`) is the release a binary runs. `qrdbd
version` prints it. It is the first of these that exists:

1. the link stamp `-X github.com/jeremyhahn/go-qrdb/pkg/release.version=<v>`,
   which `make build` and the Docker image set;
2. the go-qrdb main module version, for `go install .../cmd/qrdbd@<version>`;
3. the version of the go-qrdb module an embedding application depends on (or of
   the versioned module that replaces it);
4. `dev` (`release.Dev`).

A local-path replacement, `(devel)`, a pseudo-version and a `+dirty` build are
all `dev`.

## Adjacent releases

Two releases are adjacent (`release.Adjacent`), and may run in one cluster,
when they are:

1. the same major.minor, with any patch level, pre-release identifier or build
   metadata;
2. consecutive minor releases of one major, `M.y` and `M.(y+1)`, major version
   zero included;
3. the last minor of major M and `(M+1).0`. The last minor of a major is
   declared data (`lastMinor` in `pkg/release`). It is empty, so every major
   boundary is refused.

Everything else is a gap, and so is a release that does not parse, an empty one
included.

`release.Check(channel, peer)` admits an adjacent peer. A `dev` binary admits
every peer. A released binary refuses a `dev` peer, because `dev` does not
parse. A refusal is a `*release.GapError` with `Channel`, `Local` and `Peer`:

```
release: enrollment: peer release "0.58.0-alpha" is not adjacent to local release "0.60.0-alpha"; a cluster runs only adjacent releases (same or consecutive minor)
```

`pkg/api/errclass` classes it `FailedPrecondition`.

Adjacency admits a peer. It does not convert a node's data. A data directory
that holds a `meta.json` per database predates the database catalog, and the
node refuses to start on it with `*database.UnmigratedDatabasesError`, changing
nothing in the directory. See
[databases/user.md](../databases/user.md#upgrading-a-node-whose-databases-predate-the-catalog).

## Channels

Every channel refuses with one of two typed errors:

- `*release.GapError`: the releases are not adjacent.
- `*clusterkeys.WireVersionError` (`Channel`, `Local`, `Peer`, `Offered`,
  `PeerProtocols`): the two sides share no wire version.

| Channel | Name in the error | Wire version | Release announced in |
|---|---|---|---|
| [Enrolment](#enrolment) | `enrollment` (release), `cluster-enrolment` (wire) | ALPN `qrdb-enroll/1` | `JoinHello`, `JoinRequest`, `JoinResponse` |
| [Raft membership](#raft-membership) | `raft-membership` | none | `cluster.Member.ReleaseVersion` |
| [Key delivery](#key-delivery) | `key-delivery` | ALPN and a request header, `qrdb-keydelivery/1` | `Envelope.ReleaseVersion` |
| [Replica forwarding](#replica-forwarding) | `replica-forwarding` | `qrdb-forward/1` in the signed assertion and REST headers | the same assertion and headers |
| [QUIC API](#quic-api) | `quic` | ALPN `qrdb-quic/3` | none |
| [Raft transport](#raft-transport) | go-quicraft's own error | go-quicraft's wire window | none |

### Enrolment

Package `pkg/clusterenroll`. The check runs on both sides.

1. The joiner reads the member's release before it sends its join token:
   `JoinHello` from the `/release` path under the join route, or a `JoinRequest`
   with `ReleaseProbe` set on the Noise and P-256 carriers. A gap stops the join
   there. A `dev` joiner skips this check. A member that answers with no release
   is refused.
2. The joiner's TLS connection offers only `qrdb-enroll/1`. A member that does
   not speak it refuses the handshake. The join route answers a connection that
   negotiated anything else with 426 Upgrade Required before it reads the body.
   The 426 carries an `Upgrade` header and a JSON body with `error`, `protocols`
   and `release_version`.
3. The member checks `JoinRequest.ReleaseVersion` before it consumes the join
   token, so the same token works once the joiner runs an adjacent release. The
   REST answer is 409, with the member's release in
   `JoinResponse.ReleaseVersion`. A join that waits for approval keeps the
   release that was checked.

The joiner turns either refusal into the typed error. A release gap is the
`*release.GapError` itself; a wire refusal is wrapped in
`*clusterenroll.FetchError`. An accepted join also carries the features the
cluster has activated, and the joiner commits them to its ledger before its
first start.

### Raft membership

Package `pkg/cluster/featuregate`. A node announces its release in its member
record. The gate checks it at two points.

**Adding a member.** The candidate's release must be adjacent to this node's
and to every other system-shard member's. The gate reads the records afresh for
each add, and again immediately before the change is proposed. It refuses with:

| Error | When |
|---|---|
| `*release.GapError` | a release is not adjacent |
| `*featuregate.UnannouncedCandidateError` | the candidate has no announced release |
| `*featuregate.UnsupportedReplicaError` | the candidate lacks a feature the group uses |
| `*featuregate.UntoldCandidateError` | a feature was activated after the candidate enrolled; enrol it again |
| `*featuregate.UnknownMemberReleaseError` | a committed member has neither a live advertisement nor a recorded release |
| `*featuregate.StaleConfigurationError` | the membership or a release changed since admission |
| `*joinattest.RefusedError` | join attestation is configured and refused the candidate |

A release gap, an unannounced candidate and an unsupported replica answer REST
409, gRPC and QUIC `FAILED_PRECONDITION`.

**Restarting a member.** `Gate.EnforceRelease` runs on every start. The
binary's release must be adjacent to every committed member's release, to the
release this node last recorded, and to every release about to join. A node that
cannot read the membership or the release history does not start. A committed
member that has announced and recorded nothing is skipped, so that a whole
cluster can start cold.

**Adds and restarts that race.** One node runs one system-shard add at a time.
Across nodes, the leader first writes a release intent for the candidate and
then lists every intent and recorded release linearizably. Of two adds that are
not adjacent to each other, at least one sees the other and is refused. A
restarting node records its release before it lists the intents, so a restart
and an add cannot both pass. An intent is removed when:

- its candidate is a committed member with a recorded release;
- its candidate is not a member, and the node that wrote it is no longer a
  committed member; or
- its candidate is not a member, this node wrote it, and no add of this node is
  in flight. An intent kept for an add whose outcome is unknown stays until
  the process restarts.

Any node removes an intent in the first two cases. Only the node that wrote it
does so in the third.

**State machines without leases.** Such a node cannot advertise features. It
starts the gate with `Gate.StartAdmission`: release admission and the restart
check run, and no feature is activated.

### Key delivery

Packages `pkg/keydelivery` and `pkg/clusterkeys`. The sender offers
`keydelivery.Protocols` in ALPN and names the same list, separated by `, `, in the
`X-Qrdb-Keydelivery-Wire` header (`keydelivery.HeaderWireVersions`). Its release
is in `Envelope.ReleaseVersion` and is bound into the HPKE info string
([RFC 9180](../reference/rfc9180.txt)), so changing it makes `Open` fail.

The receiver checks in this order:

| Check | Refusal |
|---|---|
| ALPN in the handshake | alert 120 when the lists share no entry |
| a key-delivery protocol was negotiated | 426, before the body is read |
| the header names a spoken version | 426, before the body is read |
| the envelope's release | 409, before the envelope is opened |

The sender returns `clusterkeys.ErrDelivery` joined with the
`*clusterkeys.WireVersionError` or the `*release.GapError`. It retries neither.
After a 426 the error names the receiver's wire versions and release. After
alert 120 both are unknown.

### Replica forwarding

Packages `pkg/auth/forward`, `pkg/auth/middleware`, `pkg/api/rest` and
`pkg/api/mcp`. A forwarding node signs its wire version (`wire_version`) and its
release (`release_version`) into the on-behalf assertion
(`forward.CallerAssertion`). The receiver verifies the signature, then checks
the wire version against `forward.WireVersions`, then the release, all before
any handler runs. REST and MCP check the wire version before they read the body.

A REST node that forwards a request to the leader also sends the
`X-Qrdb-Forward-Release` and `X-Qrdb-Forward-Wire` headers. The leader checks
them before authentication, so the check also holds when authentication is
disabled and there is no assertion. The leader treats any request with one of
these headers, or `X-Quicraft-Forward-Hops`, as a forward.

| Transport | Wire version refused | Release gap |
|---|---|---|
| REST | 426 (the leader's header check adds `Upgrade: qrdb-forward/1`) | 409 |
| MCP | 426 | 409 |
| gRPC | `FAILED_PRECONDITION` | `FAILED_PRECONDITION` |
| QUIC | `FAILED_PRECONDITION` | `FAILED_PRECONDITION` |

Each refusal carries the typed error's text. A refused forward never falls back
to another authentication method and is never served anonymously.

### QUIC API

Packages `pkg/api/quic/wire` and `sdk/go/transport/quic`. Clients and replica
forwarding negotiate the frame protocol by ALPN from `wire.Protocols()`, which
holds the current identifier and at most one previous one. It holds
`qrdb-quic/3` only.

A peer that offers none of them is refused in the handshake with TLS alert 120,
`no_application_protocol` (QUIC error `0x178`). `Connect` in the Go SDK returns
an error that names the protocols it offered and does not retry. The replica
`FrameForwarder` returns `*clusterkeys.WireVersionError` at once.

### Raft transport

go-quicraft negotiates the Raft wire version. Each message batch and snapshot
chunk carries the sender's `WireVersion`, and go-quicraft checks it before the
message reaches the shard. It accepts the versions in `Host.WireWindow`: its
current version and the previous one. It drops messages from a peer outside the
window with a `*quicraft.WireVersionMismatchError`, which matches
`proto.ErrUnsupportedVersion`.

go-qrdb adds no negotiation of its own and reads neither `WireWindow` nor
`PreviousWireVersion`. Whether it should use the window is still an open
question for the owner, and no test covers a gap in the Raft wire version.

A Raft command is `[op:1][payload]` and carries no version. A new command is
used only after its feature is active.

## Feature gate

Package `pkg/cluster/featuregate`. A gated feature is a Raft command, field or
behaviour that an older binary does not have. `Gate.Enabled` is false for it
until the whole cluster has activated it. Activation is permanent and covers
every shard. Before it, an operation that needs the feature takes its older path
or is refused as not yet active.

`featuregate.Supported()` lists the features of a build:

`guarded-writes`, `cluster-shard-ids`, `prefix-compaction`, `node-compaction`,
`cluster-seal`, `import-staging`, `range-delete`, `prefix-move`,
`audit-append`, `vector-engine`, `timeseries-retention`, `lease-checkpoint`,
`per-node-barrier-keys`, `verifiable-log`, `rolling-migration`, `tenant-undo`,
`verifiable-log-keys`, `vector-manhattan`, `command-caps`,
`lock-create-revision-token`, `transaction-reads`, `verifiable-log-audit`,
`pending-user-ttl`, `verifiable-log-drop`, `verifiable-log-sealed`,
`ordered-unique-check`, `index-rescope`, `index-catalog`,
`verifiable-log-audit-once`, `etcd-txn`, `credential-sealed-values`,
`index-key-order`, `index-key-order-record`, `index-key-order-unique`,
`index-name-ranges`, `etcd-txn-read-options`, `index-unique-strict`,
`index-name-ranges-rebuild`.

A build with a data tag also lists that tag's data feature
(`pkg/cluster/featuregate/data_features.go`, row `feature-data-manifest`,
[plans/2781.md](../plans/2781.md)):

| Data feature | Build tag |
|---|---|
| `timeseries-data` | `qrdb_ts` |
| `vector-data` | `qrdb_vector` |
| `vlog-data` | `qrdb_vlog` |
| `sql-data` | `qrdb_sql` |

A data feature says that a data directory holds, or its cluster may write, the
data of the tag. Only a build with the tag supports it. A cluster's gate
activates it like any other feature, once every system-shard member's build
supports it, and each member commits it to its ledger then, before any data of
the tag is written. After that activation a build without the tag refuses the
directory, whether or not it holds such data, with an `UnsupportedFeatureError`
that names the feature and the tag.

### Activation

1. **Prepare.** Every system-shard member, witnesses included, advertises the
   feature. Each writes it as `prepared` in its ledger and then announces that
   under `recorded/`.
2. **Decide.** One member writes the decision `activated` by compare-and-swap.
   The first decision wins.
3. **Commit.** Each member reads the decision, writes the feature to its ledger
   as activated, and acknowledges it under `committed/`.
4. **Enable.** Once every committed member has acknowledged, the activation key
   is written, and every gate enables the feature from it.

A gate refreshes every 5 s (`DefaultRefreshInterval`). While a round waits for
acknowledgements it looks again after a fifth of the refresh interval, held
between 50 ms and 1 s.

The ledger is `feature-activations.json` (`featuregate.LedgerFile`) in the
node's data directory, with the lists `prepared` and `activated`.

### Replicated keys

All are on the system shard under `__sys:cluster/features/`.

| Key | Holds |
|---|---|
| `nodes/{replica}` | a node's advertised features and release |
| `recorded/{feature}/{replica}` | the replica's ledger holds the feature as prepared |
| `decision/{feature}` | the decision: `activated`, `withdrawn` or `open` |
| `committed/{feature}/{replica}` | the replica's ledger holds the feature as activated |
| `activated/{feature}` | the feature is on |
| `told/{feature}/{replica}` | the replica was told of the activated feature |
| `releases/{replica}/{release}` | a release the replica ran; `/pending` is appended until its restart check passes |
| `release-intents/{candidate}/{release}/{claimant}/{config change ID}` | a release about to join |

### Rollback

A node may go back from N+1 to N until a feature that N does not have is
decided. A `prepared` ledger entry does not stop it.

After the decision, the N binary refuses with
`*featuregate.UnsupportedFeatureError`, which names the feature:

- `featuregate.CheckLedger` refuses a data directory whose ledger lists the
  feature as activated. It runs before any shard starts, so the replica applies
  no entry.
- `featuregate.CheckActivated` refuses when the cluster's decision or activation
  key says the feature is activated. It covers a node that was down when the
  cluster decided.

The ledger check runs before log replay, so a binary that lacks an activated
feature is never handed a command of that feature. The row
`cluster-feature-agreement` in [SPEC.md](../SPEC.md) (#2782) adds agreement on the
data-path features a binary is built with: a node whose set differs from the
cluster's is refused at join and at start.

A state machine that receives a command it does not know refuses that entry and
continues with the next one. It does not stop the shard. **Open:** whether a
replica must stop there instead, as a second guard behind the ledger check, is
an owner decision.

**A standalone node** has no cluster to decide and uses every feature of its
build from its first start. `qrdbd` and the Go SDK's `node.NewStandaloneNode`
both check the ledger and then commit every supported feature to it, except the
data features (`featuregate.StartupFeatures`), before the store opens. A
downgrade to a binary that lacks one of them is refused. The data features are
left out because a standalone directory that never held such data must still
start on a build without the tag.

Every other start without a clustered Raft host reads the ledger too, before
`lifecycle.ClaimRunMode` makes the first write under the directory: `qrdbd`
(`cmd/qrdbd/start.go`), the Go SDK's in-process server
(`sdk/go/standalone/server.go`) and the desktop application's embedded server
(`cmd/qrdb/bindings_server.go`). A refused start leaves the directory as it
was. Tested by `TestStandaloneStart_RefusesUnsupportedLedgerFeature` in each of
the three.

### A round that cannot finish

An activated decision cannot be withdrawn. If a member never acknowledges it,
the feature stays off everywhere. Each gate logs the members it waits for, at
Info, with their replica IDs in the field `waiting_on`:

```
feature gate: activated feature stays off until these system-shard members commit it; remove a member that will not return from the system shard
```

Restart the member on a binary that has the feature, or remove it from the
system shard. The round counts committed members only.

### Withdrawal

`Gate.Withdraw` stops a feature that is not yet decided. It is for a cluster in
which one member will not upgrade.

| Surface | Call |
|---|---|
| CLI | `qrdb cluster features withdraw <feature>`, with `--assume-yes` (`-y`, default false) to skip the prompt |
| REST | `POST /admin/features/withdraw` |
| gRPC, Unix socket | `WithdrawFeature` |
| QUIC | `admin.WithdrawFeature` |
| MCP | `qrdb_feature_withdraw` |
| Go SDK | `ClusterClient.WithdrawFeature` |

It needs the permission `admin:feature_withdraw`, which only the system tenant
can hold. The node that answers withdraws for its own system-shard replica. The
decision becomes `withdrawn` and lists each replica that withdrew. Every member
then drops the feature's `prepared` entry and its `recorded/` key.

| Refusal | Reason | Class |
|---|---|---|
| `*featuregate.WithdrawActivatedError`: the decision is `activated` | `FEATURE_WITHDRAW_ACTIVATED` | `FailedPrecondition` |
| `*featuregate.UnknownFeatureError`: the node's binary does not gate the feature | `FEATURE_UNKNOWN` | `InvalidArgument` |
| `*service.FeatureWithdrawUnsupportedError`: the node has no feature gate, as on a standalone node | none | `Unimplemented` |

There is no undo command. Once every replica that withdrew has left the system
shard, a gate turns the decision to `open`, and the feature may activate again.

### Nodes embedded through the Go SDK

A clustered node (`sdk/go/node`) runs the same checks in the background once the
system shard has a leader. Until they pass, it refuses data-plane calls with a
retryable refusal.

If they refuse the node, it is quarantined. It withdraws its member record and
its feature advertisement, closes its Raft host, ends its open streams, and
refuses every data-plane call. `Node.Refusal` returns the error. The node needs
a release that fits and a restart.

## Clients and older servers

The capability report lists the active features in `activeFeatures` (gRPC and
Unix `active_features`, Go SDK `CapabilitiesResponse.ActiveFeatures`). A node
that gates nothing lists every feature of its build.

**Pending-user TTL.** Before it sends a `CreateUser` with a pending TTL, the Go
SDK reads the report on REST, gRPC, QUIC, Unix and MCP. It sends the request only
if the report lists `pending-user-ttl`.

| Case | Result |
|---|---|
| the feature is not listed | `*transport.CapabilityUnsupportedError`, nothing sent |
| the report is refused on permissions | the same error, with the `*transport.RequestError` in its chain, nothing sent |
| the report cannot be read | the read error, wrapped, nothing sent |
| the server still answers without `PendingExpiresAt` | the SDK deletes the account and returns `*transport.CapabilityUnsupportedError` |
| the TTL is empty or zero | sent without a TTL, and the report is not read |

A grant of `users:create` also grants the capability report
(`internal/impliedgrant`), so a caller without `admin:capabilities` can create
users with a TTL.

**Tenant placement policy.** Before it sends a `CreateTenant` with a placement
policy, the Go SDK reads the report on the same five transports. It sends the
request only if the report lists `serving-set-placement`. A server without the
feature drops the field and would create the tenant unrestricted.

| Case | Result |
|---|---|
| the feature is not listed | `*transport.CapabilityUnsupportedError`, nothing sent |
| the report is refused on permissions | the same error, with the `*transport.RequestError` in its chain, nothing sent |
| the report cannot be read | the read error, wrapped, nothing sent |
| the create has no placement policy | sent, and the report is not read |

Reading the report needs `admin:capabilities`, or a grant that includes it.

**Tenant status filter.** The SDK sends the filter and checks the answer
(`transport.EnforceStatusFilter`). If a returned tenant does not match, the
server ignored the filter, and the SDK returns
`*transport.CapabilityUnsupportedError` and no tenants.

## Standards

- **[Semantic Versioning 2.0.0](../reference/semver-2.0.0.md)** defines how
  releases are written and compared. It promises no compatibility between 0.y
  releases, so [Adjacent releases](#adjacent-releases) defines adjacency itself.
- **[RFC 7301](../reference/rfc7301.txt)** defines ALPN. The client offers a list,
  the server picks one, and the server refuses with alert 120 when none match.
  The identifiers are opaque: no version is parsed out of them.
- **[RFC 9000](../reference/rfc9000.txt)** and
  **[RFC 9846](../reference/rfc9846.txt)** carry ALPN in the TLS 1.3 handshake of
  a QUIC connection.

Code that speaks the previous release's wire is allowed only behind a version
list, which holds at most one previous version.

## Tests

The cluster tests are in `test/integration` and drive the CLI over every
transport. They run from one source tree:

- `buildUpgradeBinaries` builds N, and an N+1 with the tag
  `qrdb_upgrade_probe`. N+1 adds the test-only feature `upgrade-probe`, its Raft
  command `OpUpgradeProbe` (`0xF0`), reached as a put under `upgrade-probe/`,
  and one more ALPN identifier.
- `buildReleaseBinary` stamps a chosen release into the same tree.

One test uses a published release: `buildReleasedBinary` builds the `qrdbd` of
v0.58.5-alpha from the module that `test/integration/testdata/released/go.mod`
pins, and starts it on a data directory of this tree after `pending-user-ttl`
is active. What that release does depends on the seal subsystem:

- With `seal.enabled: false` it refuses the directory with
  `featuregate.UnsupportedFeatureError`. The error names the first active
  feature the release lacks, which need not be `pending-user-ttl`.
- With the seal subsystem on, the default and under every strategy including
  `none`, there is no typed refusal. This tree writes Pebble's logs as framed
  encrypted files (`pkg/seal/encfs`), which that release cannot read. It exits
  with `encfs: unwrapped DEK has unexpected length` before it reads the active
  features. It serves nothing and names no feature.

No test runs two published releases against each other.

| Build tag | Effect |
|---|---|
| `integration` | compiles the tests in `test/integration` |
| `qrdb_upgrade_probe` | builds the synthetic N+1: `pkg/cluster/featuregate/upgrade_probe.go`, `pkg/service/upgrade_probe.go`, and the ALPN list `qrdb-quic/4-probe`, `qrdb-quic/3` |
| `qrdb_upgrade_gap`, with `qrdb_upgrade_probe` | changes the ALPN list to `qrdb-quic/5-gap`, `qrdb-quic/4-probe`, so the build shares no identifier with N |

The last two tags are for tests only. The tests in `test/integration` build no
binary with `qrdb_upgrade_gap`.

```bash
make test-upgrade-probe                         # unit tests of the synthetic N+1
make integration-test-clustering                # rolling upgrade and withdrawal tests, with the other clustering tests
make integration-test-cluster-verification      # includes the refused data directory tests
make integration-test-identity-rbac             # includes the pending TTL tests
```

The files of the tests below are `rolling_upgrade_cli_test.go`, `rolling_upgrade_mixed_cli_test.go`,
`rolling_upgrade_version_cli_test.go`, `feature_withdraw_cli_test.go`,
`upgrade_refuse_test.go`, `upgrade_released_cli_test.go` and
`users_pending_cli_test.go`.

| Test | Proves |
|---|---|
| `TestRollingUpgrade_RollForward_CLI` | a three-node roll from N to N+1 under load loses no write, and its history is linearizable (`test/clusterproof/cmd/historycheck`) |
| `TestRollingUpgrade_MixedCluster_CLI` | both mixed clusters serve every transport on every node and forward in both directions |
| `TestRollingUpgrade_RollBackBeforeActivation_CLI` | N+1 rolls back to N before activation and the data reads back |
| `TestUpgrade_OldBinaryRefusesActivatedDataDir_CLI` | after activation the N binary refuses the data directory, and the replicas agree once the node is back on N+1 |
| `TestUpgrade_PendingUserTTLActivatedRefusesV0585_CLI` | the published v0.58.5-alpha refuses a data directory with `pending-user-ttl` active, with the seal subsystem off |
| `TestRollingUpgrade_StandaloneBack` | a standalone data directory refuses the older binary |
| `TestRollingUpgrade_VersionGapRefused_CLI` | N and N+2 refuse each other |
| `TestRollingUpgrade_UnannouncedCandidateRefused_CLI` | a candidate with no announced release is refused |
| `TestRollingUpgrade_EnrolmentAcrossVersions_CLI` | N and N+1 nodes join each other's cluster |
| `TestRollingUpgrade_EnrolmentWithoutLeases_CLI` | a member is admitted on a state machine without leases |
| `TestRollingUpgrade_KeyDeliveryAcrossVersions_CLI` | tenant barriers work in a mixed cluster |
| `TestRollingUpgrade_KeyEnvelopeAcrossVersions_CLI` | a sealed envelope passes between N and N+1 in both directions, and a gap is refused |
| `TestT9_PreActivationGating` | a gated operation is held back until every member runs N+1, then works |
| `TestFeatureWithdraw_MixedCluster_CLI` | a withdrawn feature never activates |
| `TestFeatureWithdraw_Activated_CLI` | an activated feature cannot be withdrawn |
| `TestUsers_CLI_PendingTTL_PerProtocol`, `TestUsers_CLI_PendingTTL_UsersCreateOnly_PerProtocol` | a pending TTL works on every transport, also with `users:create` alone |

The gate's own tests are in `pkg/cluster/featuregate`, the ledger's in
`cmd/qrdbd` and `sdk/go/node`, and the SDK refusals in `sdk/go/transport`.
