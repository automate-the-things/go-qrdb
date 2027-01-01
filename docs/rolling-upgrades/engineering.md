# Rolling Upgrades — Engineering

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-11-23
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

This document goes with the SPEC row `rolling-upgrades` ([SPEC.md](../SPEC.md),
issue #1628). It states the release negotiation as built:
the set of adjacent releases a node accepts (SPEC clause (1)), what each
node-to-node channel announces and where it refuses a gap (clauses (2) and
(3)), the feature gate (clause (4)), the review of the row against the
standards it cites, the review questions and their status, and the test map
(clause (6)). It designs nothing beyond the SPEC row; what is still open is
named under [Delivery](#delivery). The user-facing account is
[clustering/user.md](../clustering/user.md) "Upgrading a cluster".

## Adjacent releases

Every `qrdbd` carries its release: `make build` and the Docker image stamp the
`VERSION` file into `pkg/release.version` with `-X`, `release.Version()` returns
it, and `qrdbd version` prints it. An application that embeds a node
(`sdk/go/node`) and is built without the stamp runs the release of the go-qrdb
module it depends on, read from its build info (`runtime/debug`), when that
module version is SemVer. A binary with neither (`go test`, `go run`, or an
embedder that replaces go-qrdb with a local path) is release `dev`
(`release.Dev`). Only a `dev` binary accepts every peer release, as explicit
development use; a released node refuses a `dev`, empty or unparsable peer
release with `*release.GapError`.

Two releases are adjacent (`release.Adjacent`, `pkg/release/release.go`), and
may run in one cluster, when they are:

1. the same major.minor, with any patch levels and pre-release identifiers;
2. consecutive minor releases of one major, `M.y` and `M.(y+1)`; before 1.0 this
   is `0.y` and `0.(y+1)`, since Semantic Versioning gives major version zero no
   compatibility promise of its own;
3. the last minor of major M and `(M+1).0`, where the last minor of M is
   declared data (`lastMinor` in `pkg/release`), added by the release that cuts
   M+1. No major boundary has shipped, so `lastMinor` is empty today and every
   major boundary is refused.

Anything else is a gap, and so is a release that does not parse (an empty
announcement included). `release.Check(channel, peer)` admits any peer when the
local build is `dev` (a test build) and an adjacent peer otherwise; a released
node refuses a `dev` peer, since `dev` does not parse. Any other peer gets a
`*release.GapError` naming the channel and both releases, for example
`release: enrollment: peer release "0.58.0-alpha" is not adjacent to local
release "0.60.0-alpha"`. The error class table maps it to
`FailedPrecondition` (`pkg/api/errclass`).

Adjacency admits a peer; it does not carry a node's data across a format the
new release no longer reads. One such limit stands before v1: a data
directory written before the database catalog (v0.51 through v0.58.1) holds a
`meta.json` per database, and a node on v0.58.2 or later refuses to start on
it with `database.UnmigratedDatabasesError` (`Manager.OpenAll`,
`pkg/database/manager.go`) rather than leave those databases' data on disk
with nothing that lists them. No data is migrated before v1 and the catalog
adopts nothing, and the node changes nothing in the directory: the operator
exports the data with the build that wrote it, or starts the new release on an
empty data directory ([databases/user.md](../databases/user.md), "Upgrading a node whose databases
predate the catalog").

## Channels

| Channel | Announced / negotiated | Where the check runs | Refusal | Package |
|---|---|---|---|---|
| Cluster enrolment | `JoinRequest.ReleaseVersion` (the joiner's release); `JoinResponse.ReleaseVersion` carries the member's release on a refusal. The first frame keeps its version ‖ suite byte (`0x01`) | the signing member, before the join token is consumed, so the same token works once the joiner runs an adjacent release; a pending join keeps the checked release | `*release.GapError`, channel `enrollment`; REST 409; the joiner rebuilds the typed gap from the response and exits | `pkg/clusterenroll` (`join_csr.go`, `join_http.go`, `pending_join.go`) |
| Cluster enrolment wire | TLS ALPN (RFC 7301) `qrdb-enroll/1`, the only identifier the joiner offers; the member's REST listener lists it beside the key-delivery identifiers and serves it as HTTP/1.1 | the TLS 1.3 handshake; then the join route, which refuses a connection that negotiated anything else before reading the CSR | `*clusterkeys.WireVersionError`, channel `cluster-enrolment`, answered REST 426 Upgrade Required; a member that does not speak the version refuses the handshake (alert 120). The joiner reports either refusal as a `*clusterkeys.WireVersionError` | `pkg/clusterenroll` (`alpn.go`, `join_http.go`), `pkg/api/rest` (`server.go`) |
| Raft membership | `Member.ReleaseVersion` in each node's member record | `featuregate.Gate.AdmitReplica` / `admitRelease` on every add, reading the member stores afresh and rechecking immediately before the proposal; `Gate.Start` refuses a restart onto a release no longer adjacent to the committed members; a node whose state machine has no leases starts the gate for release admission alone (`Gate.StartAdmission`: the restart release check, the release record and admission reads of the stored records, no activation) | `*release.GapError`, channel `raft-membership`; a candidate with no announced release is `*featuregate.UnannouncedCandidateError`; gRPC and QUIC `FAILED_PRECONDITION`, REST 409 | `pkg/cluster` (`membership.go`), `pkg/cluster/featuregate` |
| Key delivery | TLS ALPN (RFC 7301) from `keydelivery.Protocols` (today `qrdb-keydelivery/2` only), offered by the sender and by the REST listener of a key-receiving node after its own entries, on the Key B `GetConfigForClient` path too; the request header `X-Qrdb-Keydelivery-Wire` (`keydelivery.HeaderWireVersions`), the sender's `keydelivery.Protocols` comma-separated (ruling 1888); then `Envelope.ReleaseVersion` (the sender's release), bound into the HPKE info string (`sealInfo`) with the envelope's suite and the recipient's offer, so none of them can be altered without failing `Open` | the TLS 1.3 handshake; then the receiver, which refuses a connection that negotiated no key-delivery protocol (h2, http/1.1 or none), then a request whose header names none of `keydelivery.Protocols`, both before the body is read, and checks the envelope release before the placement gate and before `Open` | alert 120 `no_application_protocol` from the handshake; REST 426 for a connection that negotiated none or a header that names none; REST 409 with the receiver's release for a release gap. No common wire version (the alert or the 426) is not a release gap: the sender returns `ErrDelivery` joined with a `*clusterkeys.WireVersionError`, channel `key-delivery`, naming the wire versions it offered and, after a 426, the recipient's wire versions and release (both unknown after the alert). A 409 is `ErrDelivery` joined with a `*release.GapError`, channel `key-delivery`. Neither is retried | `pkg/keydelivery` (`protocol.go`, `hpke.go`, `keydelivery.go`), `pkg/clusterkeys` (`receiver.go`, `sender.go`), `pkg/api/rest` (`server.go`) |
| Replica forwarding (REST, gRPC, QUIC, MCP) | `CallerAssertion.WireVersion` (JSON `wire_version`), the forwarding node's forwarding wire version (`forward.WireVersion`, today `qrdb-forward/1`; the receiver accepts `forward.WireVersions`, the current one first and at most one previous), and `CallerAssertion.ReleaseVersion` (JSON `release_version`), its release, both inside the signed on-behalf assertion. REST, gRPC and MCP listeners negotiate `h2` / `http/1.1` by ALPN, so the wire version cannot travel in the handshake | the receiving node, after the assertion's signature verifies: the wire version first, then the release, both before any handler. On REST and MCP the signature-verified wire version (`forward.SignedVersions`) is checked before the body is read; the gRPC interceptor receives a decoded message, so there the check follows the decode | a wire version it does not speak, or none (no compatibility path, ruling 1354): `*clusterkeys.WireVersionError`, channel `replica-forwarding`, naming both sides' wire versions and both releases, never admitted; a release that is not adjacent: `*release.GapError`, channel `replica-forwarding`; the release gap answers REST and MCP 409 (never the opaque 401, never admitted anonymously), gRPC and QUIC `FAILED_PRECONDITION`. The wire-version refusal answers REST 426 Upgrade Required, MCP 426 (no bearer challenge, never admitted anonymously), gRPC `FAILED_PRECONDITION` and QUIC `FAILED_PRECONDITION` (`statusWireVersion`; the QUIC wire has no Upgrade Required code), each carrying the `WireVersionError` text; never the authentication fallback | `pkg/auth/forward` (`assertion.go`, `signed_versions.go`), `pkg/auth/middleware` (`onbehalf.go`, `rest.go`, `grpc.go`), `pkg/api/mcp` (`auth.go`), `pkg/api/quic` (`auth.go`) |
| QUIC frame protocol (clients and replica forwarding) | TLS ALPN (RFC 7301) from `wire.Protocols()`: the current identifier first and at most one previous; today `qrdb-quic/3` only (`protocols_release.go`; the test-only `qrdb_upgrade_probe` and `qrdb_upgrade_gap` builds swap the list) | the TLS 1.3 handshake | alert 120 `no_application_protocol` (QUIC error `0x178`), never a decode failure; the Go SDK reports it as a typed, non-retryable refusal; the replica `FrameForwarder` returns `*clusterkeys.WireVersionError`, channel `quic`, at once without retrying | `pkg/api/quic/wire`, `pkg/api/quic` (`replica_forward.go`), `sdk/go/transport/quic` |
| Raft transport | ALPN `quicraft`; each message batch and snapshot chunk carries the sender's go-quicraft `WireVersion`. In v1.0.0-rc.2, which `go.mod` requires, `WireVersion` and `PreviousWireVersion` are both 1, so the window (`WireWindow`) has one member | go-quicraft, before the message reaches the shard | go-quicraft `*WireVersionMismatchError` (`errors.Is` `proto.ErrUnsupportedVersion`): the peer's messages are dropped while it is outside the window. go-qrdb does not read it or `Host.WireWindow` | go-quicraft (Q3, clause (7), open) |
| Raft command encoding | `[op:1][payload]`, no version; a new command is used only after its feature activates (clause (4)) | the feature gate, before proposing | `UnsupportedFeatureError` / the documented pre-activation fallback | `pkg/protocol`, `pkg/cluster/featuregate` |
| SDK request fields | `activeFeatures` in the capability report (ruling 1888, Q5 (b)): `pending-user-ttl` and `serving-set-placement` are each listed once that feature is active | every Go SDK transport (REST, gRPC, QUIC, Unix, MCP), before a TTL-bearing `CreateUser` (`pendingttl.Require`): it reads the server's capability report and does not send the TTL unless the report lists `pending-user-ttl`; any failed read refuses it, a read refused on permissions included (review finding #2465), and `users:create` also grants the capability report (`internal/impliedgrant`) so a provisioner without `admin:capabilities` still sends its TTL. REST, QUIC and MCP omit a zero TTL from the wire (`pendingttl.Wire`). Before a `CreateTenant` that carries a placement policy, every one of those transports reads the same report and does not send the create unless it lists `serving-set-placement` (`placementsend.Require`): a server without the feature drops the field and would create the tenant unrestricted; any failed read refuses it too. After the TTL-bearing create, `transport.EnforcePendingTTL` still checks the answer: one without `PendingExpiresAt` means the server dropped the TTL, so the account is deleted again; after a `status`-filtered tenant list (`transport.EnforceStatusFilter`, #1651): a returned tenant outside the filter means the server dropped it, so no tenants are returned | `*transport.CapabilityUnsupportedError`, before the send or after the account is deleted again, never success; a failed report read is returned wrapped, the create unsent | `sdk/go/transport/internal/pendingttl`, each transport's `CreateUser`; `sdk/go/transport/internal/placementsend`, each transport's `CreateTenant`; the post-response checks in `sdk/go/transport` (on main from #1587 and #1651) |

**Key delivery with a node of an earlier release.** This release speaks
`qrdb-keydelivery/2` only. Every earlier release that negotiates the channel's
wire version, from v0.59.0-alpha on, speaks `qrdb-keydelivery/1` only: what
counts is the wire version a node offers, not its release number. A node that
speaks version 1 and a node of this release refuse each other's key deliveries
at the TLS handshake (alert 120), whichever of the two sends: there is no window in which
both wire versions are spoken, although the two releases may be adjacent and
run in one cluster. While the upgrade is under way a replica therefore gets no
tenant key from a node on the other side of it, and a delivery to it succeeds
once both ends run this release. A key is delivered when a tenant's home group
or a dedicated-Raft database is placed and when a replica is added or moved,
and the end of the upgrade sends nothing by itself. Each of these therefore
asks every node it would deliver to for its node key before it stores the
placement (`Sender.CheckTenantKeyDelivery`). A node that shares no wire version
refuses the operation with the `*clusterkeys.WireVersionError`, which names the
node (`PeerNode`; gRPC and QUIC `FAILED_PRECONDITION`): that replica is not
placed, and the operation is repeated once the named node runs this release. A
node that has an admin address and does not answer with its node key refuses
the operation too: which wire version it speaks is not known, and a delivery
that fails after the placement is stored is not repeated. That error names the
node and matches `clusterkeys.ErrNodeKeyFetch` (gRPC and QUIC `UNAVAILABLE`);
nothing is stored, and the same operation succeeds once the node answers. A
home group is placed on every node of the cluster, so each of them that has an
admin address has to answer. A node without an admin address is not asked, and
neither is any node for a tenant whose key is not shipped. No operation goes on
past a node that does not answer: a move asks the node it moves to and not the
one it moves from, so a replica still moves off a lost node.

The check is made before a placement is stored, and never for one that already
is. A placement stored before this check existed, with a replica whose node got
no key, does not heal by itself: placing the tenant's home group again returns
the stored placement and sends no key. A node of an earlier release does not
make the check, so no tenant or dedicated-Raft database is to be placed, and no
replica added or moved, from such a node while the upgrade is under way.

**Feature gate (clause (4)).** Each node advertises its features.
`Gate.Enabled` is true only once a feature is activated cluster-wide (every
member advertises it), and activation is permanent; per-group early enablement
was removed because log replay to a rolled-back replica diverges.
`Gate.CheckActivated` refuses to start a binary that lacks an activated feature
(`UnsupportedFeatureError`). A node embedded through the Go SDK that the release
check refuses (an activated feature it lacks, `UnsupportedFeatureError`, or a
release gap to the cluster's members, `*release.GapError`) is quarantined: it
withdraws its member record and feature advertisement, closes its Raft host (it
neither votes nor replicates) and refuses every data-plane call with the
refusal, which `Node.Refusal` returns (`sdk/go/node/feature_gate.go`).

**Admission across leaders and restarts.** Release admission is rechecked
immediately before a membership change is proposed. The per-node `proposeMu`
serialises adds through one leader from that recheck to the add's outcome. A
release intent, `{ReleaseIntentPrefix}{candidate, path-escaped}/{release}/{claimant
replica ID}/{bound configuration change ID}`, is claimed (`PutIfAbsent`) before
the proposal and every live
intent and release record is then listed linearizably: of two non-adjacent
adds, through the same or different leaders, at least one sees the other's
intent and is refused with the release gap. `EnforceRelease` records the
restarting member's release before it lists the intents, so a restart and an
add across each other cannot both pass. An intent is retired by one of two
rules. Recorded: its candidate is a committed member with a release record of
its own. Own and idle: its candidate is not a committed member, the claimant is
this node, and its `proposeMu` is free (no add of this node is between claim
and outcome). A system-shard configuration change ID past an intent's bound one
does not retire it: go-quicraft checks the ID before it enqueues the add, not
when the add is applied, so an add paused after that check can still commit.
An intent of another claimant is kept until its candidate records a release
or the claimant retires it, so an add still in flight is never forgotten. go-quicraft #1192
(a configuration check on the Raft worker at the proposal boundary) is no
longer needed for the release rule; it stays a hardening item
([plans/1628.md](../plans/1628.md) "rw1628wa").

Documents that said version equality was required and change with this row:
[clustering/user.md](../clustering/user.md) "Upgrading a cluster",
[release/architecture.md](../release/architecture.md) "Version equality is the
compatibility statement" (module tags; cluster adjacency is this document),
[api-server/api.md](../api-server/api.md) "Version skew", and
[multi-tenancy/architecture.md](../multi-tenancy/architecture.md)
"No backward-compatibility code" (scoped by Q4).

## Standards review

- **Semantic Versioning 2.0.0** ([reference copy](../reference/semver-2.0.0.md)).
  Item 4 says that under major version zero "anything may change at any time".
  SemVer therefore gives no compatibility promise between 0.y releases. The row
  defines "adjacent" itself ([Adjacent releases](#adjacent-releases)); it does
  not rely on SemVer for that.
- **RFC 7301 (ALPN)** ([reference copy](../reference/rfc7301.txt)). A client
  offers its protocol list and the server picks one. If none match, the server
  sends the `no_application_protocol` (120) alert (§3.2). Offering the current
  and the previous identifier, as an ordered list, is how a TLS channel
  negotiates under the standard. The identifiers are opaque byte strings. The
  version is not parsed out of them.
- **RFC 9000 / RFC 9846** (already indexed). QUIC carries ALPN in the TLS 1.3
  handshake, and QUIC connections without an agreed ALPN fail. Replica
  forwarding and the Raft transport inherit this.
- Non-TLS framing (the enrolment request, the on-behalf assertion, the Raft
  `WireWindow`) has no external standard. It
  follows the same rule: the sender states its release, the receiver checks it
  against its range, and a value outside it is a typed refusal.

## Questions for review

The owner ruled on Q4 (a) and approved the SPEC row text as written. Q5 is
answered by ruling 1354 (owner decision 224): no capability probe and no
code that exists only for an earlier alpha release. Q1 and Q2 are settled by convention. Q3 stays open.

1. **What "adjacent" means before 1.0.** Adopted; see
   [Adjacent releases](#adjacent-releases).
2. **Rollback.** Adopted: N+1 back to N is supported only while no
   feature that N+1 introduced has been activated. After activation, the N
   binary refuses to start (`UnsupportedFeatureError`), before any Raft
   shard starts, from the activation ledger in its data directory
   (`featuregate.LedgerFile`, written by the N+1 gate before it enables a
   feature), so it applies none of the feature's log entries. Tested by T3
   and T4.

   A standalone node (a single-node configuration, whose Raft host has no
   transport and so no feature gate) has no cluster to decide an
   activation and uses every feature of its build from its first start.
   Its `qrdbd` start therefore commits every feature it supports, except
   the data features below, to the ledger right after `featuregate.CheckLedger` passes and before any shard
   starts (`checkFeatureLedger`, `cmd/qrdbd/feature_gate.go`; owner
   decision QR-4c Q6, ruling 1888). An older binary that lacks one of those
   features refuses the data directory with `UnsupportedFeatureError`: a
   standalone downgrade across a release that adds a gated feature is
   refused. Tested by `TestCheckFeatureLedger_*` (`cmd/qrdbd`). The Go
   SDK's embedded standalone node (`node.NewStandaloneNode`, engine-direct,
   no feature gate) does the same: it checks the ledger before it opens or
   claims anything, refusing a feature it lacks or a ledger it cannot read,
   and once its run mode is claimed commits the same features
   before its store opens. Tested by `TestNewStandaloneNode_*Ledger*` and
   `TestNewStandaloneNode_OlderBinaryRefusesTheDataDir` (`sdk/go/node`).
   Every other start without a clustered Raft host reads the ledger too,
   before `lifecycle.ClaimRunMode` makes the first write under the directory:
   `qrdbd` (`cmd/qrdbd/start.go`), the Go SDK's in-process server
   (`sdk/go/standalone/server.go`) and the desktop application's embedded
   server (`cmd/qrdb/bindings_server.go`). A refused start leaves the
   directory as it was. Tested by
   `TestStandaloneStart_RefusesUnsupportedLedgerFeature` in each of the three.

   Four features say that a data directory holds, or its cluster may write,
   the data of a build tag, and only a build with the tag supports them
   (`pkg/cluster/featuregate/data_features.go`, row `feature-data-manifest`,
   [plans/2781.md](../plans/2781.md)): `timeseries-data` (`qrdb_ts`),
   `vector-data` (`qrdb_vector`), `vlog-data` (`qrdb_vlog`) and `sql-data`
   (`qrdb_sql`). The start-up recording of a standalone node leaves them out
   (`featuregate.StartupFeatures`), because a standalone directory that never
   held such data must still start on a build without the tag. A cluster
   member's ledger gives no such guarantee: the gate activates a data feature
   like any other, once every system-shard member's build supports it, and
   each member commits it to its ledger then, before any data of the tag is
   written. After that activation a build without the tag refuses the
   directory whether or not it holds such data. A build without the tag
   refuses a ledger that records one, with an `UnsupportedFeatureError`
   that names the feature and the tag.

   Activation is decided once per feature, by a cluster decision record at
   `__sys:cluster/features/decision/<feature>` with the state `activated`
   or `withdrawn`. The record is written by compare-and-swap from absent
   (`PutIfAbsent` on the system shard, in standalone and Raft), so the
   first decision wins and every later writer reads it. The ledger holds a
   feature in one of two states:

   - `prepared`: written before the member announces the feature under
     `__sys:cluster/features/recorded/` and before any decision. The N
     binary starts normally on a prepared entry.
   - `committed` (the ledger's `activated` list): written only after the
     member reads an `activated` decision, and before it acknowledges it.
     The N binary refuses to start on a committed entry, naming the
     feature.

   No member enables a decided feature until every member has committed
   it: each member, after its ledger holds the feature `committed`,
   writes its acknowledgement at
   `__sys:cluster/features/committed/<feature>/<replica>`, and the
   activation key at `__sys:cluster/features/activated/<feature>`, which
   every gate enables the feature from, is written only once every
   committed system-shard member, replicas and witnesses, has
   acknowledged. Until that round completes no member proposes an entry
   that needs the feature. Every node of the system shard, a witness-only
   node included, runs the gate whose activation pass writes its
   `committed/` key (`pkg/backend/raft` builds a gate for any host with a
   node identity), so a round completes on a cluster with witnesses
   (`TestAllCommitted_EveryMemberWitnessesIncluded`). A peer's
   acknowledgement wakes no gate; while its round waits, a gate runs its
   next activation pass after `roundPoll` (a fifth of the refresh, between
   50 ms and 1 s) rather than the refresh, so the round completes within
   about a second of the last acknowledgement
   (`TestGate_RoundCompletesWithoutWaitingForTheRefresh`).

   **An activated decision whose round cannot finish.** Once the decision
   reads `activated`, `Withdraw` refuses (`FEATURE_WITHDRAW_ACTIVATED`),
   and the feature stays off on every member until every committed member
   has acknowledged. A member that never will -- permanently gone, or
   restarted on a binary without the feature -- holds the
   feature neither enabled nor withdrawable. Each gate logs, at Info, the
   members its round waits on whenever that set changes
   (`feature gate: activated feature stays off until these system-shard
   members commit it`, field `waiting_on`, replica IDs), and the end of the
   wait once. The recovery is one of: restart the member on a binary with
   the feature (it commits from the record and acknowledges), or remove it
   from the system shard (`allCommitted` counts only committed members, so
   the round then completes without it). The refusal text names both.
   Tested by `TestCommit_LogsTheMembersTheRoundWaitsOn`.

   An activation that loses or aborts before the decision leaves members
   at `prepared`, so rollback stays open. A member down while the cluster
   decided holds the feature `prepared` only, and the round waits for it:
   restarted on a binary with the feature it commits from the record and
   acknowledges, completing the round. Restarted on a binary without the
   feature, it never acknowledges, so the round never writes the activation
   key and no member enables the feature: no entry that needs it exists.
   A release that carries #2123 also refuses that member at startup
   (`featuregate.CheckActivated` reads the `activated` decision, not only
   the activation key). A release before #2123 reads only the activation
   key, so it starts normally; it is held off by the open round, not by a
   startup refusal. Tested by
   `TestRealStore_DownMemberRestartedOnNRefusesBeforeEnable`, standalone
   and Raft. The decision record
   can also be `withdrawn`, through `Gate.Withdraw` (`pkg/cluster/featuregate`,
   owner item 476). The operator reaches it with
   `qrdb cluster features withdraw <feature>` over every transport (REST
   `POST /admin/features/withdraw`, gRPC and Unix `WithdrawFeature`, QUIC
   `admin.WithdrawFeature`, MCP `qrdb_feature_withdraw`, embedded
   `WithdrawFeature`), which needs the cross-scope `admin:feature_withdraw`
   and withdraws on behalf of the answering node's system-shard replica; see
   [the clustering API](../clustering/api.md#cluster-feature-withdrawal).
   A feature the answering node's binary does not gate is refused with
   `*UnknownFeatureError` (`FEATURE_UNKNOWN`). With no decision, `Withdraw` creates a withdrawn record naming
   this member; an `open` record turns withdrawn at its epoch; a withdrawn
   record gains this member. Each rewrite is a compare-and-swap, so a
   withdrawal racing the activation resolves on the decision key, and an
   `activated` record refuses with `*WithdrawActivatedError`
   (`FEATURE_WITHDRAW_ACTIVATED`). Once the
   withdrawal stands, every member drops its `prepared` ledger entry and
   its `recorded/` key (`ClearPrepared`), so N starts on its data
   directory. The withdrawal clears itself: when the committed system-shard
   membership holds none of the members that withdrew, a gate turns the
   record back to `open` at the next epoch by compare-and-swap, and the
   activation may run again. The decision record's states are tested by
   `TestRealStore_*`, standalone and Raft; the withdrawal and its clear by
   `TestWithdraw_NamesSelfAndIsIdempotent`, `TestWithdraw_Refusals`,
   `TestWithdraw_FromOpenKeepsEpoch`, `TestWithdraw_RestartClearsPrepared`,
   `TestWithdraw_AutoClearAfterRemovalThenActivates`,
   `TestWithdraw_NoAutoClearWhileOneWithdrawerRemains` and
   `TestClearPrepared`, all in `pkg/cluster/featuregate`; the operator
   command end to end by `TestFeatureWithdraw_MixedCluster_CLI` (an N member
   refuses, the N+1 member withdraws on every transport, and the feature
   never activates once every member runs N+1) and
   `TestFeatureWithdraw_Activated_CLI` (an activated feature is refused), in
   `test/integration/feature_withdraw_cli_test.go`.
3. **The go-quicraft seam.** Open for the owner. go-quicraft has built its
   side: the pre-release pin of the Raft wire version ended at v1.0.0-rc.1,
   and from there a release that changes the layout of a message batch or a
   snapshot chunk bumps `WireVersion` and sets `PreviousWireVersion` to the
   version it replaces. v1.0.0-rc.2, which `go.mod` requires, still has both
   at 1, so no two versions differ yet. A go-quicraft before v1.0.0-rc.1 also
   says 1, whatever its layout, so the number does not tell its wire apart.
   Recommendation: go-qrdb consumes `WireWindow` and adds no Raft-level
   negotiation of its own. go-qrdb uses neither `WireWindow` nor
   `PreviousWireVersion` today (clause (7)), and the Raft leg of T5 waits on
   the answer and on a go-quicraft release whose two versions differ.
4. **SPEC Boundaries ban on compatibility shims** ([SPEC.md](../SPEC.md)
   Boundaries; [multi-tenancy/architecture.md](../multi-tenancy/architecture.md)
   "No backward-compatibility code"). Speaking release N's wire from N+1 is
   compatibility code. Ruled: the ban is
   scoped. Code that speaks exactly one previous release's wire, behind the
   version negotiation and deleted in the release after, is allowed
   (`wire.Protocols` keeps at most one previous identifier). Any other shim
   stays banned.
5. **How a client learns what a server supports** (the #1601 TTL case).
   There is no capability bit and no release-version comparison in the SDK.
   Every Go SDK transport checks the answer to a TTL-bearing `CreateUser`
   (`transport.EnforcePendingTTL`): an answer without `PendingExpiresAt`
   means the server dropped the TTL, so the account is deleted again and
   `*transport.CapabilityUnsupportedError` returned, never success. The
   tenant list `status` filter is checked the same way: the SDK checks the
   returned statuses (`transport.EnforceStatusFilter`).
   **Send-side refusal (clause (5)).** docs/SPEC.md line 204, clause (5),
   requires the SDK to refuse before it sends a field the server would
   drop. The owner decided how (ruling 1888, QR-4a (b)): one capability
   entry per gated feature, shown only once that feature is activated; the
   release version is not offered to clients for this. Before a
   TTL-bearing `CreateUser`, every Go SDK transport reads the capability
   report (`pendingttl.Require`, `sdk/go/transport/internal/pendingttl`)
   and, when `activeFeatures` does not list `pending-user-ttl` (a server
   that predates the list, or one where the feature is not active yet),
   returns `*transport.CapabilityUnsupportedError` without sending the
   create. A report that cannot be read refuses the create too, the read
   error wrapped, a read refused on permissions included (review finding
   #2465). So that a provisioner holding `users:create` but not
   `admin:capabilities` (the case
   `TestUsers_CLI_PendingTTL_UsersCreateOnly_PerProtocol` keeps) can still
   send its TTL, a role grant of `users:create` also grants the capability
   report (`internal/impliedgrant`, applied in the RBAC authorizer's role-grant
   resolution, so an ABAC denial of `admin:capabilities` stays final and a
   delegation's scope is never widened; the permissions listing and the
   Authorize endpoint report the same). The permission refusal stays in the
   error chain beside the `CapabilityUnsupportedError`. An older server lacks that grant and refuses the
   report, so such a caller's TTL create is refused there. Ruling 1354 (owner decision 224: alpha
   releases carry no backward compatibility) removed the row's earlier
   pending-user-ttl capability bit and SDK pre-flight; the per-feature
   entry of ruling 1888 replaces them. `EnforcePendingTTL` and
   `EnforceStatusFilter` came to main with #1587 and #1651 and stay. A peer
   node of an earlier alpha release announces no release and is refused on
   every node-to-node channel ([Channels](#channels)), never served by a
   fallback. The permission a
   TTL-bearing create needs is an owner question (owner-questions.md,
   12-05) and is not changed here.
6. **An N binary that meets an N+1 command in its log** (clause (3): never a
   decode failure or divergence). The owner decided (ruling 1888, Q7 (b)):
   the activation check runs before log replay, so the case cannot occur.
   An N+1 command enters the log only once its feature is activated, and
   activation waits until every system-shard member has committed the
   feature to its ledger (see Rollback, above). Every start reads that
   ledger (`featuregate.CheckLedger`) before any shard starts: `qrdbd`
   through `checkFeatureLedger` (`cmd/qrdbd/feature_gate.go`), the Go SDK's
   clustered host in `sdk/go/node/node.go` and its standalone node in
   `node.NewStandaloneNode`. An N binary on a member's data directory
   therefore refuses with `*featuregate.UnsupportedFeatureError` naming the
   feature before its replica is handed any entry, and applies none.
   Tested by T4, which commits gated commands while the member is down so
   that its log has entries the N binary has no handler for.

## Test plan

All tests are CLI multi-protocol end-to-end tests, with no sleeps (waits are on
observed state). They are in `test/integration`, feature `clustering`
(`test/integration/features.mk`, `make integration-test-clustering`), and run
in the CI shard "Integration". **N** is the first release that carries this
row. Each test states which pair of builds it runs on:

- **Synthetic N+1.** The N+1 build is the same tree built with the
  `qrdb_upgrade_probe` tag (`buildUpgradeBinaries`,
  `test/integration/rolling_upgrade_helpers_test.go`). It registers the
  test-only feature `upgrade-probe` with one gated replicated operation, the
  test-only Raft command `OpUpgradeProbe` (opcode `0xF0`), reachable from the
  CLI as a put under `upgrade-probe/`, so that T4 and T9 run against a feature
  the older side lacks; it also offers an extra ALPN identifier ahead of
  `qrdb-quic/3`. Version tests stamp distinct releases into the same tree
  (`buildReleaseBinary`), so N, N+1 and N+2 announce real, parseable releases.
- **Released pair.** No release differs from the one before it in feature
  support yet: v0.58.5-alpha and earlier lack the pending-user TTL (feature
  `pending-user-ttl`, #1587). Once the first release that carries #1587 and
  this row is tagged, T1-T4, T6 and T7 also run on the released pair, which is
  not run yet. The released pair is the newest release of the newest minor and
  the newest release of the previous minor, so the pair is always one minor
  apart. Two patch releases of one minor are never the pair. The T4
  `pending-user-ttl` activation case runs on a fixed historical pair: the build
  of this tree against v0.58.5-alpha, whose `qrdbd` is built from the module
  `test/integration/testdata/released/go.mod` pins (`buildReleasedBinary`).
  - With `seal.enabled: false`, v0.58.5-alpha refuses a member's data directory
    with `featuregate.UnsupportedFeatureError`. It names the first activated
    feature it reads and lacks, which need not be `pending-user-ttl`: this tree
    activates others too (`index-catalog` in the run observed).
  - With the seal subsystem on, the default and under every strategy including
    `none`, it gives no typed refusal. This tree writes Pebble's logs in the
    framed encrypted-file layout (`pkg/seal/encfs`), which that release cannot
    read, so it exits opening the first MANIFEST with `encfs: unwrapped DEK has
    unexpected length`, before it reads the activated set. It serves nothing
    and names no feature.

| Test | What it proves | Test |
|---|---|---|
| T1 | Roll a three-node cluster N → N+1 one node at a time under a recorded workload. The clusterproof linearizability checker (`test/clusterproof/cmd/historycheck`) passes on the history, and no write is lost. | `TestRollingUpgrade_RollForward_CLI` |
| T2 | Mid-upgrade clusters, 2×N + 1×(N+1) and 1×N + 2×(N+1). Every transport serves through the CLI on every node, and forwarding works in both directions. | `TestRollingUpgrade_MixedCluster_CLI` |
| T3 | Roll back N+1 → N before activation. Data written during the mixed phase reads back. | `TestRollingUpgrade_RollBackBeforeActivation_CLI` |
| T4 | After activation, an N binary refuses to start, with the typed error naming the feature (the test-only feature on the synthetic pair). Probe commands committed while the member is down are in the log the N binary would replay: its log shows no apply of `OpUpgradeProbe` and no unknown-opcode or absent-capability refusal. After the member rejoins on N+1, every shard's replicas agree on state hash and record count at one applied index (clause (3), Q7 (b)). The `pending-user-ttl` case runs on the fixed historical pair with the seal subsystem off (Released pair, above). | `TestUpgrade_OldBinaryRefusesActivatedDataDir_CLI`, `TestUpgrade_PendingUserTTLActivatedRefusesV0585_CLI` |
| T5 | Version-gap refusal (N and N+2): enrolment returns the typed refusal naming both releases and the founders keep exactly their members on every transport; a QUIC client offering no protocol the node speaks ends in alert 120; a candidate with no announced release is refused. The Raft `WireWindow` leg waits on Q3. | `TestRollingUpgrade_VersionGapRefused_CLI`, `TestRollingUpgrade_UnannouncedCandidateRefused_CLI` |
| T6 | Enrolment across versions: an N+1 node joins an N cluster, and an N node joins an N+1 cluster before activation. | `TestRollingUpgrade_EnrolmentAcrossVersions_CLI` |
| T7 | Key delivery across versions, in both directions. | `TestRollingUpgrade_KeyDeliveryAcrossVersions_CLI` |
| T8 | An SDK with the TTL field → a server whose capability report does not list `pending-user-ttl`: the create is refused with `*transport.CapabilityUnsupportedError` before it is sent, on every SDK transport, and a create without a TTL still succeeds. A server that lists it and still answers without `PendingExpiresAt`: the account is deleted again and the create returns the same error (`EnforcePendingTTL`). Any failed report read refuses it, one denied on permissions included; `users:create` grants the report. A zero TTL is not sent. The CLI run against a real older server waits on the released pair. | `TestRESTCreateUser_OlderServerRefusesPendingTTL`, `TestGRPCUser_CreateUser_OlderServerRefusesPendingTTL`, `TestE2E_CreateUser_OlderServerRefusesPendingTTL` (QUIC), `TestUnixRT_CreateUser_OlderServerRefusesPendingTTL`, `TestTransport_CreateUser_OlderServerRefusesPendingTTL` (MCP), the matching `*_DroppedPendingTTLUndone` tests, `TestRESTCreateUser_CapabilityReadDeniedRefuses`, `TestRESTCreateUser_CapabilityReadFailureRefuses`, `TestE2E_CreateUser_CapabilityReadDeniedRefuses`, the `*_ZeroPendingTTLOmitted` tests, `TestWire_ZeroIsOmitted`, `TestAuthorize_UsersCreateAlsoGrantsCapabilities`, `TestAlsoGrantedBy`, `TestRequire_*`, `TestEnforcePendingTTL_*`, `TestUsers_CLI_PendingTTL_UsersCreateOnly_PerProtocol` |
| T9 | Pre-activation gating. In both mixed configurations, the test-only gated operation invoked on an N+1 member is refused with the typed not-yet-active error (or takes the N path) on every transport, no member's Raft log carries the new command, and the N members keep applying. After every member runs N+1 and the feature activates, the same operation succeeds and replicates to every member. | `TestT9_PreActivationGating` |

## Delivery

PR #2076 delivers, on the row branch:

1. The release stamp and the adjacency rule (`pkg/release`: `Version`,
   `Adjacent`, `Check`, `GapError`), and `qrdbd version`.
2. Release announcement and gap refusal on enrolment, Raft membership
   admission (including the restart check and the unannounced-candidate
   refusal), key delivery and replica forwarding, with the REST, gRPC, QUIC
   and MCP codes above; the typed wire-version refusal
   (`*clusterkeys.WireVersionError`) on key delivery (alert 120 or 426) and
   on replica forwarding (the signed `wire_version` of the on-behalf
   assertion); ALPN lists on the QUIC channels, typed in the Go SDK;
   release intents that serialise admission across leaders and against
   restarts, retired once their candidate records or when they are this
   node's own and no add of it is in flight; and release
   admission on a state machine without leases (`Gate.StartAdmission`).
   The key-delivery sender also names its wire versions in the
   `X-Qrdb-Keydelivery-Wire` request header, and the receiver answers 426
   to a header naming none of them before it reads the envelope; the REST
   and MCP on-behalf path refuses an unspoken signed `wire_version` before
   it reads the body; `wire.Protocols()` lists the QUIC ALPN identifiers
   current first, and the replica forwarder maps alert 120 to
   `*clusterkeys.WireVersionError` at once.
3. The cluster-wide feature gate with permanent activation and the Go SDK
   node quarantine; the decision record's withdrawal (`Gate.Withdraw`, the
   operator's `qrdb cluster features withdraw`) and
   its automatic clear once every withdrawing member is removed.
4. The standalone ledger (Q6 (a), ruling 1888): a standalone `qrdbd`
   commits every feature of its build, except the four data features, to
   the data directory's ledger before its shards start
   (`checkFeatureLedger`, `cmd/qrdbd/feature_gate.go`), so an older binary refuses the data
   directory naming the feature (`TestRollingUpgrade_StandaloneBack`).
   The Go SDK's embedded standalone node (`node.NewStandaloneNode`) checks
   and writes the same ledger.
5. The synthetic N+1 build and tests T1-T7 and T9.

What remains open:

- **Clause (7), Q3 and the Raft leg of T5**: go-quicraft v1.0.0-rc.2 has the
  version window; go-qrdb does not use it, and Q3 is open for the owner.
- **Released-pair runs**: T1-T4, T6 and T7 on two releases start once a
  release carrying this row is tagged. The fixed historical pair runs now, with
  the seal subsystem off; with it on, v0.58.5-alpha fails untyped.
- **The Q7 backstop**: ruling 1888 decided Q7 (b), and that recommendation
  keeps option (a), a replica that stops on a command it has no handler
  for, as a backstop behind the ledger check. That backstop is not built.
  Each state machine answers such an entry with a capability refusal and
  moves past it (`TestPebbleStateMachineRefusesUnknownOpcodeWithoutHalting`,
  `TestMVCCEngineUpdateRefusesUnknownOpcodeWithoutHalting`). Only the
  ledger check keeps the entry from reaching an N binary. The backstop waits
  on an owner decision, because it reverses an earlier fix: a replica that
  stops on an opcode it has no handler for lets any client that can propose
  stop the shard, so such an entry was made a capability refusal under
  every build (the two tests above pin that). An N binary cannot tell an
  N+1 opcode from a client's unknown one, so the backstop cannot halt on
  the first alone. Options: (a) leave the ledger check as the only guard;
  (b) halt only on an entry that carries a feature marker no client can
  set, which needs a log format change; (c) halt as Q7 (a) says and accept
  that a client can stop a shard again.
- **Clause (5) send-side refusal (Q5, decided (b) by ruling 1888)**: the
  per-feature capability entry is built: `activeFeatures` in the capability
  report on every transport (REST, gRPC and Unix `active_features`, QUIC,
  MCP) and `transport.Capabilities.ActiveFeatures` in the Go SDK, filled by
  `service.AdminService.Capabilities` from its host
  (`featuregate.ActiveNames`: a feature the host enables; every feature of
  the build on a host that gates nothing), tested by
  `TestAdminService_Capabilities_ActiveFeaturesFollowTheHost` and
  `TestActiveNames`. The SDK refusal before a TTL-bearing `CreateUser` to a
  server that does not list `pending-user-ttl` is built on every Go SDK
  transport (`pendingttl.Require`, T8). Open: its CLI run against a real
  older server, which waits on the released pair. A caller without
  `admin:capabilities` reads the report through `users:create`
  (`internal/impliedgrant`, review finding #2465).
