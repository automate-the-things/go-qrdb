// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

// Package featuregate decides when a Raft group may be sent a command that
// only newer binaries can apply.
//
// A replica that meets a command its binary does not know refuses it and
// writes nothing, while its up-to-date peers apply it: in a group with mixed
// binaries the replicas diverge. The gate closes that window. Each node
// advertises the features its binary implements in a lease-backed record in
// the replicated system store (cluster.Advertiser over AdvertisementPrefix),
// keyed by its system replica ID and carrying its raft address, so a node
// that stops -- or is rolled back to a binary that does not advertise --
// stops counting when its lease expires.
//
// A feature is enabled for a group when every replica of the group that
// applies the log (voters and observers; witnesses keep no state machine)
// runs a binary that advertises it. A record counts only while its (replica
// ID, raft address) pair is a current member of the system shard, and a
// member of any other group is matched to a record by raft address, since
// placement assigns dedicated shards their own replica IDs.
//
// Once every system-shard member -- every node -- advertises a feature, the
// feature is ACTIVATED: recorded permanently under ActivationPrefix, and
// enabled for every group from then on with one atomic load. Activation is
// what makes a downgrade impossible: a binary that has this gate refuses to
// start while the cluster has activated a feature it lacks
// (*UnsupportedFeatureError). A binary that predates the gate cannot
// refuse, so a cluster that has activated a feature must never be rolled
// back below the release that introduced it.
//
// Before activation the decision is per group, from committed membership,
// cached per group on a generation that every advertisement change and every
// background refresh advances, so the write path does no membership read and
// no store read on a cache hit. A cached decision can lag a membership change
// by at most one refresh; that is safe only because a replica is never added
// to a group on a node that does not advertise every feature the group uses
// (AdmitReplica, enforced on every add path), so a membership change can only
// ever remove support the cache still assumes -- the lagging answer for a
// group that lost a non-supporting member is "not enabled", the side every
// binary understands.
//
// A node that is not yet a member can be admitted only when it advertises:
// either the feature advertisement or, under dynamic membership, the member
// registration carries its features (cluster.Member.Features), and both are
// lease-backed, so a node counts only while it is running the binary that
// wrote the record.
package featuregate

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/joinattest"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// GuardedWrites is protocol.OpGuarded: a write carried with compares the
// state machine evaluates at the write's own log position.
const GuardedWrites feature.Feature = "guarded-writes"

// VectorEngine is the vector command set (protocol.OpVectorNamespaceCreate
// and its siblings, 70-77): new Raft opcodes an old binary would refuse as
// unknown while its up-to-date peers applied them, diverging the group
// exactly as an unguarded OpGuarded would. Unlike GuardedWrites there is no
// older, ungated command these fall back to proposing -- a database's vector
// writes are refused with a typed feature-gate error until the feature is
// enabled for its group, rather than proposed unguarded
// (docs/vectors/engineering.md "Target: the vector engine", "Commands").
const VectorEngine feature.Feature = "vector-engine"

// ClusterShardIDs is cluster-wide shard ID allocation: every raft database
// claims its shard ID from one replicated high-water mark (shard.Claimer)
// instead of a per-node counter, and no caller may name one. It adds no Raft
// command -- the claim is the KV engine's existing compare-and-set -- but the
// claim itself waits for it: on a host that gates features, every claim, and
// so every raft database create, is refused with *NotActiveError
// until the feature is active cluster-wide (lifecycle's shard claimer).
// Activation also applies the gate's downgrade rule: once every node claims, a
// binary that allocates locally can neither start nor be admitted as a
// replica, so no node can re-issue a shard ID another holds.
const ClusterShardIDs feature.Feature = "cluster-shard-ids"

// PrefixCompaction is protocol.OpMVCCCompactPrefix -- a compaction confined
// to one database's keyspace prefix, with a compaction floor per prefix --
// and protocol.OpCompactionState, the replicated scheduled-compaction state
// (policy and samples) those compactions run from. One gate: both arrived
// together, and a replica that applies one applies the other.
const PrefixCompaction feature.Feature = "prefix-compaction"

// NodeCompaction is protocol.OpMVCCCompactNode: a compaction of the node
// keyspace -- every key outside all database namespaces.
const NodeCompaction feature.Feature = "node-compaction"

// ClusterSeal is cluster-wide sealing: every node reads the replicated seal
// records under "__sys:cluster/seal/" and seals itself when one says so (see
// pkg/clusterseal). A node that does not read them would keep serving after a
// cluster seal, so the records are written and enforced only once the feature
// is ACTIVATED -- enforcement is per node, not per Raft group, so per-group
// enablement is not the right test.
const ClusterSeal feature.Feature = "cluster-seal"

// ImportStaging is protocol.OpImportStage: a chunked import session's
// metadata and staged chunks, written directly into the state machine's
// raw keyspace (bound to the session's lease) rather than through the MVCC
// store or the KV engine, so they are structurally unreachable from the
// client data plane -- the fix for go-qrdb#576's security review finding
// that the session's earlier MVCC-backed staging was only a discovery
// guard, not storage isolation. ImportBegin refuses with
// *feature.NotActiveError until every replica of the group can apply
// the opcode.
const ImportStaging feature.Feature = "import-staging"

// RangeDelete is protocol.OpDeleteRange: the deletion of every live key in a
// range as one entry -- the batch of single deletes over them, never a
// storage range tombstone -- which keyspace reclaim uses to remove a dropped
// database's keys in one proposal per chunk. A replica that does not know
// the opcode would refuse it while its peers deleted the keys, so it is
// proposed only once every replica of the group can apply it.
const RangeDelete feature.Feature = "range-delete"

// PrefixMove is protocol.OpMVCCMovePrefix: the move of every live key under a
// source prefix to the same suffix under a destination prefix, with a few
// extra puts and single-key deletes, as one entry at one revision -- the
// sqlite-vfs staged-commit publish (Q2 A of docs/decisions/sqlite-vfs-build.md,
// Tenant Agent ruling 1115). It is proposed only once every replica of the
// group can apply it; its apply carries no build tag, so every binary that
// carries it advertises it.
const PrefixMove feature.Feature = "prefix-move"

// TransactionReads is a read (protocol.OpMVCCRange) in a transaction branch,
// answered in the transaction's apply result beside its succeeded flag. A
// replica built before reads refuses the op while its peers answer it, so a
// transaction holding one is proposed only once every replica of the group
// can apply it.
const TransactionReads feature.Feature = "transaction-reads"

// EtcdTxn is the extended transaction format (protocol.CmdFlagTxnExtended)
// an etcd Txn maps to: ranged deletes, prev_kv per op, range_end and lease
// compares and nested transactions, all in one entry at one revision. A
// replica built before it reads the format's trailers as noise and applies a
// different transaction than its peers, so a transaction using it is proposed
// only once every replica of the group can apply it.
const EtcdTxn feature.Feature = "etcd-txn"

// EtcdTxnReadOptions is protocol.OpFlagReadOptions in the extended
// transaction format: a Txn read's limit, keys-only and count-only, and the
// open upper bound of a read or ranged delete, applied by the engine so the
// reply cap is charged on the answer the client asked for. A replica built
// before it refuses the flagged op as unknown while its peers apply it, so a
// transaction using it is proposed only once every replica of the group can
// apply it.
const EtcdTxnReadOptions feature.Feature = "etcd-txn-read-options"

// AuditAppend is protocol.OpAuditAppend: a deterministic, apply-time-assigned
// append (or retention prune) to a tenant's replicated audit hash chain. A
// replica that does not implement it would apply nothing for an opcode it
// cannot decode -- UnknownOpError in both engine families -- while its peers
// commit the chain, so no replica may be sent it until every replica of the
// group can apply it. See docs/audit/architecture.md#cluster-wide-replicated-trail.
const AuditAppend feature.Feature = "audit-append"

// TimeSeriesRetention is protocol.OpTSApplyRetention: a new Raft opcode an
// old binary would refuse as unknown while its up-to-date peers applied it,
// diverging the group exactly as an unguarded OpGuarded would. The
// server's leader-driven retention scheduler (pkg/server's
// retentionScheduler) proposes it only once every replica of the group can
// apply it (docs/time-series/engineering.md "Retention enforcement").
const TimeSeriesRetention feature.Feature = "timeseries-retention"

// LeaseCheckpoint is protocol.OpLeaseCheckpoint: the leader's replicated
// record of how much TTL each long-lived lease had left, which a new leader and
// a restarted replica count the lease's deadline from. A replica that does not
// know the opcode would apply nothing while its peers record the checkpoint,
// so a leader checkpoints no lease until the feature is enabled for the group;
// until then a new leader grants every lease a full TTL, as it did before
// (docs/leases/architecture.md "Keep-alive").
const LeaseCheckpoint feature.Feature = "lease-checkpoint"

// PerNodeBarrierKeys is per-node barrier initialisation: an isolated tenant's
// barrier is initialised by every serving node from the barrier owner's signed
// init statement under "__sys:cluster/barrier/init/" (see pkg/barrierinit),
// each node holding its own key rather than one carried between them. It adds
// no Raft command -- the statement rides the existing guarded write -- but a
// node that predates it neither reads the statement nor initialises its own
// key, so it would never serve the tenant. Like ClusterSeal it is enforced per
// node, so it is judged by ACTIVATION: until then an isolated tenant create is
// refused (docs/multi-tenancy/architecture.md "Feature gate and upgrade").
const PerNodeBarrierKeys feature.Feature = "per-node-barrier-keys"

// VerifiableLog is protocol.OpVerifiableLog: a deterministic, apply-time
// create, append, checkpoint or body expiry on a named verifiable log. A
// replica that does not implement it answers the opcode with UnknownOpError
// while its peers grow the log, so no replica may be sent it until every
// replica of the group can apply it. Its apply carries no build tag, so every
// binary that carries it advertises it. See
// docs/decisions/verifiable-log.md, section 3.
const VerifiableLog feature.Feature = "verifiable-log"

// RollingMigration is the per-node step record of a cluster encryption
// migration (clustermig.ClusterMigration.Steps): the coordinator hands the
// recycle to one owner at a time, and each owner recycles only on its turn.
// A node that predates it ignores the steps and recycles at once, which with
// a peer down loses quorum, so no request carries steps until every node
// can honour them. Like ClusterSeal it is enforced per node by each node's
// reconciler, so it is judged by ACTIVATION.
const RollingMigration feature.Feature = "rolling-migration"

// TenantUndo is the undone tenant tombstone and its per-node cleanup
// acknowledgements: an undone tenant create leaves a tombstone in an undone
// state, every serving node records under "__sys:tenants-undone-ack/" that it
// has cleaned up its own leftovers, and a create reuses the undone ID only
// once every serving node has. A node that predates it never writes an
// acknowledgement, so a reuse would wait on it forever; it is judged by
// ACTIVATION, and until then an undone create retires its ID as a deletion
// does (docs/multi-tenancy/architecture.md).
const TenantUndo feature.Feature = "tenant-undo"

// VerifiableLogKeys is the head-signing-key wire of protocol.OpVerifiableLog:
// the Create body that frames the descriptor and the log's sealed key record,
// and the RotateKey sub-type. A replica that implements only VerifiableLog
// refuses both, and its peers would create or re-key the log without it, so
// neither is proposed until every replica of the group can apply them. Its
// apply carries no build tag, so every binary that carries it advertises it.
// See docs/databases/architecture.md.
const VerifiableLogKeys feature.Feature = "verifiable-log-keys"

// VerifiableLogAudit is the audit instance of protocol.OpVerifiableLog: the
// trusted AuditAppend sub-type that chains an audit event into the tenant's
// log instance "system/audit". A replica that predates it refuses the
// sub-type while its peers advance the instance's chain, and the replicas
// diverge, so the replicated audit logger keeps
// proposing OpAuditAppend until every replica of the group can apply it. Its
// apply carries no build tag, so every binary that carries it advertises it.
// See docs/databases/architecture.md.
const VerifiableLogAudit feature.Feature = "verifiable-log-audit"

// VerifiableLogAuditOnce is the AuditAppendOnce sub-type of
// protocol.OpVerifiableLog: an audit-instance append the state machine
// deduplicates by a key attribute (a tenant deletion's deletion_id). A
// replica that predates it halts on the sub-type, so the replicated audit
// logger refuses EmitOnce until every replica of the group advertises it.
const VerifiableLogAuditOnce feature.Feature = "verifiable-log-audit-once"

// VerifiableLogDrop is the DropDatabase sub-type of protocol.OpVerifiableLog:
// it reclaims the logs of one incarnation of a dropped database. A replica
// that implements only VerifiableLog has no handler for it and halts its
// apply, so the database service proposes it only once every replica of the
// group can apply it, and refuses a drop of a database with logs until then.
// Its apply carries no build tag, so every binary that carries it advertises
// it. See docs/databases/architecture.md.
const VerifiableLogDrop feature.Feature = "verifiable-log-drop"

// VerifiableLogSealed is the AppendSealed sub-type of protocol.OpVerifiableLog:
// a barrier database's append, each entry carrying its leaf hash and its body
// sealed under the database's barrier key before propose. A replica that
// implements only VerifiableLog has no handler for it and halts its apply, so
// the database service proposes it only once every replica of the group can
// apply it, and refuses a barrier database's append until then. Its apply
// carries no build tag, so every binary that carries it advertises it. See
// docs/databases/architecture.md.
const VerifiableLogSealed feature.Feature = "verifiable-log-sealed"

// VerifiableLogCosignatures is the AddCosignatures sub-type of
// protocol.OpVerifiableLog, which stores cosignature lines with a log's
// checkpoint, and a log descriptor that configures cosigners. A replica that
// implements only VerifiableLog has no handler for the sub-type and halts its
// apply, and one that predates the cosigners decodes the descriptor without
// them and would persist it so; the log service therefore creates a log with
// cosigners, and adds cosignatures, only once every replica of the group can
// apply them. Its apply carries no build tag, so every binary that carries it
// advertises it. See docs/databases/architecture.md.
const VerifiableLogCosignatures feature.Feature = "verifiable-log-cosignatures"

// PendingUserTTL is the pending-user expiry: User.PendingExpiresAt and the
// reaper's ExpiryClaim on the user record, and the "__reap/" markers the
// pending-user reaper writes. A binary without it decodes a user record
// without those fields and drops them on its next update of the record, so
// a TTL-bearing create is refused (feature.NotActiveError) and the reaper
// does not sweep until the feature is active cluster-wide.
const PendingUserTTL feature.Feature = "pending-user-ttl"

// IndexCatalog gates the index catalog: the record of a secondary index's
// definition that the apply batch of its create writes (index.CatalogKey),
// from which an engine opened over storage that outlived the create -- a
// reopened standalone store, a snapshot recovery -- restores the index. The
// record is replicated state: it is in replica hashes and travels in
// snapshots. A member that predates it writes no record, so a group whose
// members disagree would diverge; the index service therefore proposes a
// create that writes the record (protocol.IndexCreateOptions.Catalog) only
// once the feature is active on the group. An index created before then is
// not in the catalog and is not restored on a fresh engine until it is
// created again.
const IndexCatalog feature.Feature = "index-catalog"

// VectorManhattan is the Manhattan (L1) distance metric on a FLAT or IVF
// vector namespace: record metric value 3 (pkg/vector DistanceManhattan),
// which a binary from before it refuses as an unknown metric while its
// up-to-date peers accept it. A Manhattan FLAT or IVF create is refused with
// a typed failed-precondition error until every replica of the group
// advertises it (docs/vectors/architecture.md).
const VectorManhattan feature.Feature = "vector-manhattan"

// CommandCaps is the admission cap a capped command carries: the
// timeseries.max_metrics trailer on OpTSWrite, OpTSWritePoint and
// OpTSWriteBatch, and the index.max_indexes field of OpIndexCreate. Every
// replica enforces the cap the command carries, so a binary from before it,
// which ignores the trailer, would admit a write its up-to-date peers refuse
// and diverge the group. Until every replica of the group advertises it the
// commands are proposed uncapped, exactly as an older binary encodes them
// (docs/time-series/engineering.md, docs/secondary-indexes/engineering.md).
const CommandCaps feature.Feature = "command-caps"

// LockCreateRevisionToken is the distributed lock's fencing token read from
// the lock key's MVCC create revision rather than from the fencing_token
// field of its stored value. A binary from before it reads the stored field,
// so until every replica of the group advertises it acquisition and reentry
// keep writing the field, with the same value (docs/distributed-locks/
// engineering.md).
const LockCreateRevisionToken feature.Feature = "lock-create-revision-token"

// OrderedUniqueCheck is the ordered unique-index pre-check of OpTransaction
// and OpBatch: a command carrying the protocol.CmdFlagOrderedUnique trailer
// replays its writes in op order, so an overwrite releases the unique values
// the key held and a later op may claim them. A binary from before it ignores
// the trailer and applies the legacy check, in which only a deleted key frees
// its values, so it would refuse a command its up-to-date peers commit and
// diverge the group. Until every replica of the group advertises it the
// commands are proposed without the trailer, exactly as an older binary
// encodes them, and keep the legacy check (docs/secondary-indexes/
// engineering.md, docs/transactions/engineering.md).
const OrderedUniqueCheck feature.Feature = "ordered-unique-check"

// IndexRescope is the key-scope rebuild of OpIndexCreate: a command carrying
// the protocol.IndexCreateOptions.Rescope flag rebuilds a same-owner index
// whose composed key scope differs at the new scope. An older binary treats
// such a re-create as idempotent success and keeps the existing index, so
// until every replica of the group advertises this feature the create is
// proposed without the flag and keeps that meaning
// (docs/secondary-indexes/engineering.md).
const IndexRescope feature.Feature = "index-rescope"

// IndexKeyOrder is the value-ordered text entry encoding of OpIndexCreate
// (index.TextEncodingVersion): a command carrying the
// protocol.IndexCreateOptions.KeyOrder flag builds, or rebuilds from its
// records, a text index whose entries sort by value. A binary from before it
// refuses the flag, and writes text entries as the raw value, so until every
// member of the group advertises this feature the create is proposed without
// the flag and every replica keeps the raw encoding
// (docs/secondary-indexes/engineering.md).
const IndexKeyOrder feature.Feature = "index-key-order"

// IndexKeyOrderRecord is the revised form of a key-order OpIndexCreate: a
// command carrying the protocol.IndexCreateOptions.KeyOrderRecord flag
// rebuilds an index only one way to the ordered encoding, keeping its
// definition, builds ordered entries only with their catalog record, and on
// the Pebble state machine stages the rebuild with that record in the apply
// batch. A binary from before it refuses the flag, and applies a key-order
// create by the earlier rules, so until every member of the group advertises
// this feature the create is proposed without the flag and every replica
// applies those rules (docs/secondary-indexes/engineering.md).
const IndexKeyOrderRecord feature.Feature = "index-key-order-record"

// IndexKeyOrderUnique is the revision of the revised key-order create that
// refuses a unique text create over records holding a value twice: a command
// carrying the protocol.IndexCreateOptions.KeyOrderUnique flag with
// KeyOrderRecord is refused as an application conflict there, where the
// release that introduced KeyOrderRecord skips the second record. A binary
// from before it refuses the flag, so until every member of the group
// advertises this feature the create is proposed without the flag and every
// replica skips duplicates alike (docs/secondary-indexes/engineering.md).
const IndexKeyOrderUnique feature.Feature = "index-key-order-unique"

// IndexUniqueStrict is the strict unique form of a revised OpIndexCreate: a
// command carrying the protocol.IndexCreateOptions.UniqueStrict flag refuses
// a unique value-ordered create whose records already hold two equal
// values, and fails its backfill rather than skip an entry a unique
// violation refuses. A binary from before it refuses the flag, and its
// revised create skips the violating entry and commits the index without
// it, so until every member of the group advertises this feature the create
// is proposed without the flag and every replica applies those rules
// (docs/secondary-indexes/engineering.md).
const IndexUniqueStrict feature.Feature = "index-unique-strict"

// IndexNameRanges is the index create that refuses a new index whose entries
// would share a key range with an index the shard holds, an index "a" beside
// an index "a:b" (go-qrdb#2753): a command carrying the
// protocol.IndexCreateOptions.NameRanges flag is refused as an application
// conflict there, where a release before it creates the index. A binary from
// before it refuses the flag, so until every member of the group advertises
// this feature the create is proposed without the flag and every replica
// applies it alike (docs/secondary-indexes/engineering.md).
const IndexNameRanges feature.Feature = "index-name-ranges"

// IndexNameRangesRebuild is the index create that refuses to rebuild an index
// the shard holds while another held index shares its key range
// (go-qrdb#2825): a command carrying the
// protocol.IndexCreateOptions.NameRangesRebuild flag is refused as an
// application conflict there, where a release before it, one that has
// IndexNameRanges included, rebuilds the index and clears the other's entries.
// A binary from before it refuses the flag, so until every member of the
// group advertises this feature the create is proposed without the flag and
// every replica rebuilds alike (docs/secondary-indexes/engineering.md).
const IndexNameRangesRebuild feature.Feature = "index-name-ranges-rebuild"

// CredentialSealedValues is the sealed credential value format: a value under
// a credential key written as the sealed magic and an AEAD body under the
// credential data key (pkg/credentials keywrap.go). A binary without it
// returns that ciphertext to a caller as the credential itself, so until every
// member advertises this feature the credential service writes values in the
// plaintext format; it reads both formats at all times.
const CredentialSealedValues feature.Feature = "credential-sealed-values"

// SQLDateMicroseconds is SQL row format version 2, and the table layout that
// carries it (service.TableLayoutCurrent): a DATE, DATETIME or TIMESTAMP
// counted in microseconds rather than nanoseconds, in rows, primary keys and
// index entries. A binary from before it refuses such a table, so until every
// member advertises this feature tables are created and written in the
// previous release's layout; once it is active a table of that layout is
// refused until it is dropped and created again (docs/sql/engineering.md).
const SQLDateMicroseconds feature.Feature = "sql-date-microseconds"

// CredentialAlgorithmHeader is the algorithm header in the credential store's
// records: a sealed credential value ("QCK2") and the wrapped credential data
// key name the algorithm they are sealed with (pkg/crypto/algparams,
// pkg/credentials keywrap.go). A binary without it does not know the value's
// magic and returns the sealed bytes to a caller as the credential itself, so
// until every member advertises this feature and CredentialSealedValues the
// credential service writes values in the plaintext format
// (docs/at-rest-algorithm-parameters/engineering.md).
const CredentialAlgorithmHeader feature.Feature = "credential-algorithm-header"

// UnsealCheckAlgorithmHeader is the unseal key check value that starts with an
// algorithm header (seal.UnsealKeyCheck), as a Shamir barrier's signed init
// statement replicates it. A binary from before it refuses that check value's
// length when it arms the barrier from the statement, so until every member
// advertises this feature no Shamir statement is claimed: the claim is refused
// with *feature.NotActiveError
// (docs/at-rest-algorithm-parameters/engineering.md).
const UnsealCheckAlgorithmHeader feature.Feature = "unseal-check-algorithm-header"

// KeyHistoryErase is protocol.OpSwapErasingHistory: the write of a destroyed
// named key's cleared record together with the removal of every earlier
// revision of that one record (docs/tenant-dek/architecture.md). A replica
// that does not know the opcode would keep the wrapped key its peers removed,
// so it is proposed only once every replica of the group can apply it; until
// then the destroy is refused with *feature.NotActiveError.
const KeyHistoryErase feature.Feature = "key-history-erase"

// ServingSetPlacement is a tenant's signed placement policy: the record under
// "__sys:cluster/placement-policy/<tenant>" (see pkg/placementpolicy) naming
// the nodes that may hold the tenant's Raft groups. It adds no Raft command --
// the record rides the existing guarded write -- but a node that predates it
// neither reads the policy nor refuses a node outside it, so it would place a
// replica the policy forbids. Like PerNodeBarrierKeys it is enforced per node,
// so a policy is accepted only once every member supports it
// (docs/plans/2210.md). It is not in supported yet: a binary advertises it
// only once it enforces the policy on every placement path and delivery
// (docs/SPEC.md row serving-set-placement), since a node that advertised it
// without enforcing would let the gate activate it, and commit it to a
// standalone ledger, while still placing replicas outside the signed set.
const ServingSetPlacement feature.Feature = "serving-set-placement"

// KeyWrapAlgorithmHeader is the wrapped-key form that starts with an algorithm
// header (pkg/crypto/algparams): what keywrap.SoftwareProvider writes, in a
// backup's envelope and a tenant's DEK keyring. A binary from before it cannot
// unwrap such a key, so until every member advertises this feature the
// provider wraps none and the write is refused with *feature.NotActiveError
// (docs/key-wrapping/engineering.md).
const KeyWrapAlgorithmHeader feature.Feature = "key-wrap-algorithm-header"

// BackupAlgorithmHeader is version 2 of the backup envelope, which names the
// AEAD of the backup's shards and manifest in an algorithm header
// (pkg/crypto/algparams) that is read before anything is opened. A binary from
// before it cannot restore such a backup, so until every member advertises
// this feature an encrypted backup is refused with *feature.NotActiveError
// (docs/at-rest-algorithm-parameters/engineering.md).
const BackupAlgorithmHeader feature.Feature = "backup-algorithm-header"

// DEKAlgorithmHeader is the form of a tenant's DEK keyring record and of the
// ciphertexts made under it in which each names its algorithm in a header
// (pkg/crypto/algparams). A binary from before it reads neither, so until every
// member advertises this feature the software keyring creates no key version
// and encrypts nothing, and the call is refused with *feature.NotActiveError
// (docs/tenant-dek/engineering.md).
const DEKAlgorithmHeader feature.Feature = "dek-algorithm-header"

// supported lists the features this binary implements. A new feature is
// added here, and to nothing else in this package; the feature of a build
// tag is appended by a file under that tag (data_features.go).
var supported = []feature.Feature{GuardedWrites, ClusterShardIDs, PrefixCompaction, NodeCompaction, ClusterSeal, ImportStaging, RangeDelete, PrefixMove, AuditAppend, VectorEngine, TimeSeriesRetention, LeaseCheckpoint, PerNodeBarrierKeys, VerifiableLog, RollingMigration, TenantUndo, VerifiableLogKeys, VectorManhattan, CommandCaps, LockCreateRevisionToken, TransactionReads, VerifiableLogAudit, PendingUserTTL, VerifiableLogDrop, VerifiableLogSealed, OrderedUniqueCheck, IndexRescope, IndexCatalog, VerifiableLogAuditOnce, EtcdTxn, CredentialSealedValues, IndexKeyOrder, IndexKeyOrderRecord, IndexKeyOrderUnique, IndexNameRanges, EtcdTxnReadOptions, IndexUniqueStrict, IndexNameRangesRebuild, SQLDateMicroseconds, KeyWrapAlgorithmHeader, BackupAlgorithmHeader, CredentialAlgorithmHeader, DEKAlgorithmHeader, UnsealCheckAlgorithmHeader, KeyHistoryErase, VerifiableLogCosignatures}

// Supported returns the features this binary implements.
func Supported() []feature.Feature {
	return slices.Clone(supported)
}

// SupportedNames returns Supported as strings, the form a cluster.Member
// advertises.
func SupportedNames() []string {
	names := make([]string, len(supported))
	for i, f := range supported {
		names[i] = string(f)
	}
	return names
}

// ActiveNames returns the names of the features this binary implements that
// enabled reports on, in Supported order: the capability report's
// activeFeatures (docs/rolling-upgrades/engineering.md, Q5). enabled is the
// host's FeatureEnabled; a nil enabled is a host that gates nothing, a
// standalone node, which may use every feature of its build at once, so
// every supported feature is active. It commits them to its ledger before
// its shards start (StartupFeatures), a data feature at its first write.
func ActiveNames(enabled func(feature.Feature) bool) []string {
	names := make([]string, 0, len(supported))
	for _, f := range supported {
		if enabled == nil || enabled(f) {
			names = append(names, string(f))
		}
	}
	return names
}

const (
	// AdvertisementPrefix is where each node's lease-backed feature
	// advertisement lives: "__sys:cluster/features/nodes/{replicaID}".
	AdvertisementPrefix = "__sys:cluster/features/nodes/"

	// ActivationPrefix is where activated features are recorded, one
	// permanent key per feature: "__sys:cluster/features/activated/{feature}".
	// It is written once the feature's committed-acknowledgement round is
	// complete (CommittedPrefix): every gate enables a feature from this
	// key, never from its decision alone.
	ActivationPrefix = "__sys:cluster/features/activated/"
	// RecordedPrefix is where each member announces that its activation
	// ledger holds a feature as prepared, before the cluster may decide
	// it: "__sys:cluster/features/recorded/{feature}/{replicaID}". A gate
	// writes the prepared entry to its ledger (synced) first and the key
	// second, and proposes the decision only once every committed
	// system-shard member's key exists. A prepared entry does not refuse
	// an older binary: rollback from N+1 to N stays possible until the
	// decision commits (rolling-upgrades clause (4)).
	RecordedPrefix = "__sys:cluster/features/recorded/"
	// CommittedPrefix is where each member acknowledges that its
	// activation ledger holds a decided feature as committed:
	// "__sys:cluster/features/committed/{feature}/{replicaID}". A gate
	// that reads an activated decision writes the committed entry to its
	// ledger (synced) first and the key second, and enables the feature
	// -- by the key under ActivationPrefix -- only once every committed
	// system-shard member's key exists, witnesses included. A member that
	// was down while the decision committed holds the feature prepared
	// only; until it restarts on a binary with the feature and
	// acknowledges, no member enables it, so no entry that needs the
	// feature reaches a log that member may replay, and its restart on a
	// binary without the feature is refused from the decision
	// (CheckActivated).
	CommittedPrefix = "__sys:cluster/features/committed/"
	// DecisionPrefix holds the cluster's one decision record per gated
	// feature: "__sys:cluster/features/decision/{feature}", a
	// decisionRecord whose State is DecisionActivated or
	// DecisionWithdrawn or DecisionOpen. It is created by create-if-absent,
	// so the first decision wins and every later writer reads the winner,
	// and it is rewritten only by compare-and-swap: Gate.Withdraw adds a
	// withdrawing member to a withdrawn record (or turns an open one
	// withdrawn), and the auto-clear turns a withdrawn record open, at the
	// next Epoch, once every member that withdrew has left the committed
	// system-shard membership. An activated record is never rewritten. An
	// activated decision is the commit point of the feature's activation:
	// a gate moves its ledger entry to committed, and acknowledges so
	// under CommittedPrefix, only after it reads it, and the key under
	// ActivationPrefix is written only once every committed system-shard
	// member has acknowledged. A binary that lacks a feature whose
	// decision reads activated is refused at startup (CheckActivated)
	// whether or not that round has completed. A withdrawn decision
	// makes every member drop its prepared ledger entry and its
	// RecordedPrefix key; an open one lets the activation run again.
	DecisionPrefix = "__sys:cluster/features/decision/"

	// ToldPrefix is the reserved key prefix of the activations a joiner was
	// told at enrolment: one replicated key "{ToldPrefix}{feature}/{replicaID}"
	// per feature the signing member returned in the enrolment reply
	// (RecordTold), written before the reply. The joiner writes those
	// features to its ledger before it persists anything else, so a told
	// key stands for the joiner's ledger until its own gate writes its
	// RecordedPrefix key. AdmitReplicaAt refuses a candidate with neither
	// key for an activated feature, and activate waits for both on every
	// live pre-membership advertisement.
	ToldPrefix = "__sys:cluster/features/told/"

	// ReleasePrefix is the reserved key prefix of recorded releases: one
	// replicated key "{ReleasePrefix}{replicaID}/{release}" per system-shard
	// member, valued with its raft address. A member's gate writes its own
	// key once it is committed, so its release outlives its advertisement
	// lease and a joiner is still compared against an offline member.
	// A restart writes "{ReleasePrefix}{replicaID}/{release}/pending"
	// (releasePendingSuffix) before its gap check: every reader takes it as
	// that member's release, but the member's own history ignores its
	// provisional records of other releases, so a refused attempt whose
	// record could not be withdrawn never refuses the previous binary.
	ReleasePrefix = "__sys:cluster/features/releases/"

	// ReleaseIntentPrefix is where a leader claims a bound system-shard
	// add before proposing it: "{ReleaseIntentPrefix}{candidate address,
	// path-escaped}/{release}/{claimant replica ID}/{bound configuration
	// change ID}", value the candidate address. The release is one the
	// candidate announced, the claimant is the replica ID of the claiming
	// leader, and the bound ID is the ConfigBinding.ConfigChangeID the add
	// is proposed under; retireIntents does not read it, since an advanced
	// configuration does not prove the add cannot commit. It is not under ReleasePrefix, so
	// parseReleases never reads an intent as a record. See ProposeBound.
	ReleaseIntentPrefix = "__sys:cluster/features/release-intents/"

	// DefaultRefreshInterval is how often the gate re-reads advertisements,
	// activations and group membership, re-subscribes a lost watch, and
	// retries activation.
	DefaultRefreshInterval = 5 * time.Second
)

// Self identifies a node by its system-shard replica ID and raft address.
// The gate knows the local node by replica ID alone -- it always supports
// every feature of its own binary -- and advertises the address the system
// shard committed for it (AdvertisedSelf).
type Self struct {
	ReplicaID uint64
	Address   string
}

// GroupMembership is the committed membership of one Raft group.
type GroupMembership struct {
	// ConfigChangeID is the log index of the configuration change that
	// produced this membership.
	ConfigChangeID uint64

	// Replicas maps each replica that applies the group's log -- voters and
	// observers -- to its raft address.
	Replicas map[uint64]string

	// Witnesses maps each witness replica to its raft address. A witness
	// applies no command, so it does not decide whether a group may use a
	// feature; it runs on a node all the same, and activation -- which
	// enables a feature everywhere -- counts it.
	Witnesses map[uint64]string
}

// MembershipSource reports a group's committed membership from local state.
type MembershipSource interface {
	GroupMembership(shardID uint64) (GroupMembership, error)
}

// ActivationKV is the slice of the replicated system KV the gate records
// and reads activations through. ListAll is a linearizable read; ListStale
// reads what this node's replica has already applied, without a leader.
// Neither may filter reserved keys. PutIfAbsent is the compare-and-swap
// from an absent key that decides a feature (DecisionPrefix): exactly one
// of concurrent writers stores its value. Get is a linearizable read of a
// key's stored value; the gate reads only a decision key it has seen
// exist (PutIfAbsent refused, or listed), so a losing writer reads the
// winning decision.
type ActivationKV interface {
	PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error)
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
	Get(ctx context.Context, key string) ([]byte, error)
	ListAll(ctx context.Context, prefix string) ([]string, error)
	ListStale(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, key string) error
}

// ActivationLister is the read side ActivatedFeatures needs: a member that
// enrols a joiner lists the activations with it (clusterenroll).
type ActivationLister interface {
	ListAll(ctx context.Context, prefix string) ([]string, error)
}

// Config configures a Gate.
type Config struct {
	// Self is the local node.
	Self Self

	// SystemShardID is the shard every node is a member of; activation
	// requires every one of its members to support a feature.
	SystemShardID uint64

	// Members reports committed group membership.
	Members MembershipSource

	// RefreshInterval overrides DefaultRefreshInterval.
	RefreshInterval time.Duration

	// Logger overrides slog.Default.
	Logger *slog.Logger

	// LedgerDir is the node's data directory, which holds the activation
	// ledger (LedgerFile). The gate records a feature there before it
	// enables it; empty records nothing (a gate with no data directory).
	LedgerDir string

	// JoinAttestation, when set, makes AdmitReplica and AdmitReplicaAt
	// refuse a replica whose node has no fresh, passing attestation (SPEC
	// row ephemeral-replica-join), before any other check. Nil asks for no
	// attestation.
	JoinAttestation *joinattest.Gate
}

// viewKey identifies one advertisement: the store it came from and the node
// that wrote it.
type viewKey struct {
	source int
	nodeID uint64
}

// Gate decides, per Raft group, whether a feature may be used, and whether a
// replica may be added on a node. It is safe for concurrent use. The zero
// Gate is not usable; build one with New.
type Gate struct {
	self        Self
	systemShard uint64

	// attest is Config.JoinAttestation: nil admits without attestation.
	attest *joinattest.Gate

	members MembershipSource
	refresh time.Duration
	logger  *slog.Logger

	// activated holds one flag per supported feature; a feature this binary
	// does not implement has no flag and is never enabled.
	activated map[feature.Feature]*atomic.Bool

	// features is supported as it stood when the gate was built: the
	// features this binary implements, in supported order. The gate reads
	// this snapshot, never the package variable, from its own goroutine
	// and its callers alike; it is not written after New.
	features []feature.Feature

	// ledgerDir holds the activation ledger; ledgerMu serialises its
	// writes. A flag in activated is set only after its feature is in the
	// ledger (recordLedger).
	ledgerDir string
	ledgerMu  sync.Mutex

	// view is the current advertisement snapshot across every store the
	// gate follows, replaced whole.
	mu sync.Mutex // serializes view replacement
	// proposeMu serializes bound system-shard additions on this node from
	// the CheckConfigBinding recheck through the add's commit or refusal
	// (ProposeBound), so no other add through this node commits between a
	// recheck and its append. An add whose outcome is ambiguous (its wait
	// timed out after it may have reached raft) keeps it held until the
	// outcome is known or the Gate closes. A waiter takes it with its
	// request's context, so it gives up when that context ends.
	proposeMu ctxLock

	// kept holds the intent keys of ambiguous adds whose outcome this
	// process never saw; retireIntents does not retire them by the Own and
	// idle rule.
	keptMu sync.Mutex
	kept   map[string]bool

	// fenceMu guards fenceClosed and the fenceWG.Add that hands proposeMu to
	// an ambiguous add's fence goroutine; Close sets fenceClosed, closes
	// fenceStop and joins fenceWG.
	fenceMu     sync.Mutex
	fenceClosed bool
	fenceStop   chan struct{}
	fenceWG     sync.WaitGroup
	view        atomic.Pointer[map[viewKey]cluster.Member]
	// viewGen counts, per advertisement store, the events apply folded into
	// view; guarded by mu. reseed installs a store's listing only when no
	// event of that store was applied while it listed, so an older listing
	// never replaces a newer event (a withdrawal would otherwise come back
	// until the next refresh).
	viewGen map[int]uint64

	// releases maps a system-shard replica ID to the releases recorded
	// under ReleasePrefix for it, replaced whole by recordRelease. It
	// stands in for a committed member whose advertisement has lapsed.
	releases atomic.Pointer[map[uint64][]string]

	// stores are the activation KV and advertisement stores Start was
	// given; admission reads them afresh rather than through view and
	// releases (see admitRelease). Nil before Start.
	stores atomic.Pointer[admissionStores]

	// refusal is the activated feature this binary lacks, once
	// CheckActivated has found one; see Refusal.
	refusal atomic.Pointer[UnsupportedFeatureError]

	// releaseRefusal is the release gap Start refused a restart with; see
	// Refusal.
	releaseRefusal atomic.Pointer[release.GapError]

	// loaded is set once CheckActivated has read the activations without
	// finding one this binary lacks; see ActivationsLoaded.
	loaded atomic.Bool

	// unleased is set by StartAdmission: recordRelease then deletes this
	// member's own unleased joiner record.
	unleased atomic.Bool

	// changed is closed and replaced whenever an activation flag flips or
	// the refusal is stored, so WaitActivated wakes without polling. The
	// lock is taken only on those changes, never by Enabled or Activated.
	changeMu sync.Mutex
	changed  chan struct{}

	// waitingOn maps a feature whose committed-acknowledgement round is
	// incomplete to the members it waits on, as last logged (noteWaiting).
	waitMu    sync.Mutex
	waitingOn map[feature.Feature]string
	// roundPending is set by an activation pass that left a round waiting:
	// the run loop then polls after roundPoll, not only on the refresh.
	roundPending atomic.Bool

	runMu   sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// ctxLock is a mutual-exclusion lock whose Lock gives up when a context
// ends. It is a 1-buffered channel: a held lock has its token in the
// channel. As with sync.Mutex, any goroutine may Unlock a held lock, which
// is how ProposeBound hands it to an ambiguous add's fence goroutine.
type ctxLock chan struct{}

func newCtxLock() ctxLock { return make(ctxLock, 1) }

// Lock takes the lock, or returns ctx.Err() without it when ctx ends
// first. A ctx that has already ended never takes the lock.
func (l ctxLock) Lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case l <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TryLock takes the lock if it is free and reports whether it did.
func (l ctxLock) TryLock() bool {
	select {
	case l <- struct{}{}:
		return true
	default:
		return false
	}
}

// Unlock releases a held lock; unlocking a free lock panics, as with
// sync.Mutex.
func (l ctxLock) Unlock() {
	select {
	case <-l:
	default:
		panic("featuregate: unlock of unlocked proposal lock")
	}
}

// New returns a gate with no advertisements and nothing activated: until a
// feature is activated cluster-wide, Enabled answers false for every group,
// local-only or not.
func New(cfg Config) (*Gate, error) {
	if cfg.Members == nil {
		return nil, &ConfigError{Field: "Members"}
	}
	if cfg.Self.ReplicaID == 0 {
		return nil, &ConfigError{Field: "Self"}
	}
	g := &Gate{
		self:        cfg.Self,
		systemShard: cfg.SystemShardID,
		members:     cfg.Members,
		refresh:     cfg.RefreshInterval,
		logger:      cfg.Logger,
		ledgerDir:   cfg.LedgerDir,
		attest:      cfg.JoinAttestation,
		activated:   make(map[feature.Feature]*atomic.Bool, len(supported)),
		features:    slices.Clone(supported),
		fenceStop:   make(chan struct{}),
		proposeMu:   newCtxLock(),
	}
	if g.refresh <= 0 {
		g.refresh = DefaultRefreshInterval
	}
	if g.logger == nil {
		g.logger = slog.Default()
	}
	for _, f := range g.features {
		g.activated[f] = new(atomic.Bool)
	}
	empty := map[viewKey]cluster.Member{}
	g.view.Store(&empty)
	noReleases := map[uint64][]string{}
	g.releases.Store(&noReleases)
	return g, nil
}

// Enabled reports whether feature may be used in shardID's group: one atomic
// load of the cluster-wide activation flag, nothing else. The flag is set
// only from the key under ActivationPrefix, which is written once every
// committed system-shard member has acknowledged the activated decision
// (CommittedPrefix): an activated decision alone leaves Enabled false, so a
// member that was down while the decision committed, and could restart on
// a binary without the feature, never replays an entry that needs it.
//
// It used to also answer true, ahead of cluster-wide activation, for a group
// whose CURRENT members all happened to advertise the feature (decide,
// below) -- etcd's rule for a cluster-version gate is that no member ever
// sees an opcode older members do not understand, and per-group early
// enablement broke exactly that: a later membership change can replace a
// supporting replica with one running an old binary -- a rolled-back node,
// or a replica removed and re-added after a downgrade -- and go-quicraft
// catches it up by REPLAYING THE GROUP'S COMMITTED LOG. An entry the group
// applied under the earlier, narrower membership that already used the
// feature is in that log; the old binary cannot apply it and diverges.
// Cluster-wide activation is permanent (CheckActivated refuses to start a
// binary that lacks an already-activated feature) specifically so this
// cannot happen: once true, Enabled can never go false for any group again.
// Before activation, a write that would use the feature keeps the documented
// resolve-time fallback instead (see docs/clustering).
func (g *Gate) Enabled(_ uint64, feature feature.Feature) bool {
	return g.Activated(feature)
}

// decide reads shardID's committed membership and reports whether every
// replica that applies its log -- and, when withWitnesses, every witness --
// is on a node that supports feature.
func (g *Gate) decide(shardID uint64, feature feature.Feature, withWitnesses bool) bool {
	group, err := g.members.GroupMembership(shardID)
	if err != nil {
		return false
	}
	system := group
	if shardID != g.systemShard {
		if system, err = g.members.GroupMembership(g.systemShard); err != nil {
			return false
		}
	}
	if len(group.Replicas) == 0 {
		return false
	}
	supporting := g.supportingAddresses(feature, system)
	for _, addr := range group.Replicas {
		if _, ok := supporting[addr]; !ok {
			return false
		}
	}
	if withWitnesses {
		for _, addr := range group.Witnesses {
			if _, ok := supporting[addr]; !ok {
				return false
			}
		}
	}
	return true
}

// supportingAddresses returns the raft addresses of the system-shard
// members -- this node included -- whose advertisement names feature. A
// record counts only while its (replica ID, address) is a current member.
func (g *Gate) supportingAddresses(feature feature.Feature, system GroupMembership) map[string]struct{} {
	view := *g.view.Load()
	supporting := make(map[string]struct{}, len(system.Replicas)+len(system.Witnesses))
	consider := func(id uint64, addr string) {
		if id == g.self.ReplicaID {
			supporting[addr] = struct{}{}
			return
		}
		for k, rec := range view {
			if k.nodeID == id && rec.Address == addr && slices.Contains(rec.Features, string(feature)) {
				supporting[addr] = struct{}{}
				return
			}
		}
	}
	for id, addr := range system.Replicas {
		consider(id, addr)
	}
	for id, addr := range system.Witnesses {
		consider(id, addr)
	}
	return supporting
}

// Supports reports whether the node at raftAddr runs a binary that
// advertises feature: this node, or any node with a live advertisement --
// feature advertisement or member registration -- naming the address and
// the feature. A node that is not yet a member is judged by its own record,
// which is lease-backed: it counts only while the node keeps it alive.
func (g *Gate) Supports(raftAddr string, feature feature.Feature) bool {
	if self, err := g.AdvertisedSelf(); err == nil && self.Address == raftAddr {
		return true
	}
	for _, rec := range *g.view.Load() {
		if rec.Address == raftAddr && slices.Contains(rec.Features, string(feature)) {
			return true
		}
	}
	return false
}

// AdmitReplica refuses, with *UnsupportedReplicaError, to add a replica of
// shardID -- voter, observer or witness -- on the node at raftAddr when that
// node does not advertise every feature the group uses: every activated
// feature, and every feature this group's CURRENT members all support.
// Go-quicraft catches a new member up by replaying the group's log, so a
// replica admitted on a node that cannot apply a feature would diverge on
// the first entry that uses it, and a proposal racing the config change
// could not be told apart from one before it. Refusing the add is what makes
// both impossible.
//
// The per-group check is decide, not Enabled, and the clearest case for why
// is the SYSTEM shard before activation: decide(systemShard, f, true) --
// every current member advertising f, witnesses included -- is the EXACT
// condition activate() waits for. Admitting a replica that does not
// advertise f onto the system shard right then would immediately make that
// condition false again, blocking activation on a node this check could
// have refused. Decide is what keeps "every current member advertises"
// true going forward rather than something activation can win and then
// immediately lose. The same decide call protects every OTHER shard the
// identical way, whether or not it is activated yet: a dedicated group's
// own current members already agreeing on a feature is what Enabled now
// deliberately ignores (see its doc comment) specifically because a FUTURE
// membership change could undo it, and admission on the join path is where
// that undoing is refused, not discovered later at apply time.
func (g *Gate) AdmitReplica(shardID uint64, raftAddr string) error {
	_, err := g.AdmitReplicaAt(context.Background(), shardID, raftAddr)
	return err
}

// admitAttested refuses, with a *joinattest.RefusedError, a replica of
// shardID on raftAddr whose node has no fresh, passing attestation, when the
// gate was configured with Config.JoinAttestation. It runs before every
// other admission check, so an unattested node is never compared, bound or
// told anything. The attestation ends with ctx.
func (g *Gate) admitAttested(ctx context.Context, shardID uint64, raftAddr string) error {
	if g.attest == nil {
		return nil
	}
	return g.attest.Admit(ctx, joinattest.Candidate{ShardID: shardID, RaftAddr: raftAddr})
}

// ConfigBinding is the system-shard configuration an admission verdict holds
// for. Required says the add must land on exactly that configuration;
// ConfigChangeID is its change ID, which is 0 for a bootstrapped membership
// before its first change -- a configuration like any other, not "unbound".
//
// A member restart changes its release without changing the configuration,
// so the change ID alone cannot tell that the verdict no longer holds.
// ReleaseDigest is the release revision the verdict compared: a canonical
// digest of the candidate's announced releases and of every compared
// committed member's releases (members in replica-ID order, each member's
// releases sorted). Candidate is the admitted Raft address, for
// CheckConfigBinding to recompute that digest. admitRelease sets both on
// every Required binding it returns.
type ConfigBinding struct {
	ConfigChangeID uint64
	Required       bool
	Candidate      string
	ReleaseDigest  string
	// CandidateReleases are the releases the candidate announced at
	// admission; ProposeBound claims each in the system KV before the add.
	CandidateReleases []string
}

// StaleConfigurationError is CheckConfigBinding's refusal: the system-shard
// configuration an admission verdict was bound to is no longer current.
type StaleConfigurationError struct {
	ShardID  uint64
	Admitted uint64
	Current  uint64
	// ReleasesChanged says the configuration is unchanged but a compared
	// member's release changed since admission (a restart on another
	// release changes no configuration).
	ReleasesChanged bool
}

func (e *StaleConfigurationError) Error() string {
	if e.ReleasesChanged {
		return fmt.Sprintf("feature gate: shard %d member releases changed since admission (configuration change %d)",
			e.ShardID, e.Current)
	}
	return fmt.Sprintf("feature gate: shard %d configuration changed since admission (admitted at change %d, now %d)",
		e.ShardID, e.Admitted, e.Current)
}

// CheckConfigBinding refuses with *StaleConfigurationError when b is
// required and the system shard's configuration change ID is no longer the
// one it was admitted against, or when the releases the verdict compared
// changed since (ReleasesChanged: a member restarted on another release,
// which changes no configuration). For the latter it reads the
// advertisements and recorded releases afresh, bounded by admitReadTimeout,
// and refuses when it cannot. The change-ID comparison is the one
// go-quicraft cannot make for change ID 0 (its configChangeIndex 0 skips the
// check), and go-quicraft makes no release comparison at all, so a caller
// runs it immediately before proposing a bound add; on the refusal it admits
// again. An unbound b, or another shard, always passes.
//
// A caller proposes a bound add through ProposeBound, which holds this node's
// lock from this check until the add commits or is refused, so no other add
// through this node commits in between. An add whose wait timed out after it
// may have reached raft stays fenced the same way until its outcome is known.
// The lock is per node: a leadership change while an add is in flight, and
// a member restarted onto another release, are serialized instead by the
// write-then-check intent ProposeBound claims in the system KV
// (claimRelease) and by EnforceRelease recording before it checks.
func (g *Gate) CheckConfigBinding(shardID uint64, b ConfigBinding) error {
	if !b.Required || shardID != g.systemShard {
		return nil
	}
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		return err
	}
	if system.ConfigChangeID != b.ConfigChangeID {
		return &StaleConfigurationError{ShardID: shardID, Admitted: b.ConfigChangeID, Current: system.ConfigChangeID}
	}
	// An activation that committed since admission must have been told to
	// the candidate too: checked again here, just before the add proposes.
	if b.Candidate != "" {
		bound, err := g.boundFeatures(context.Background())
		if err != nil {
			return err
		}
		if _, err := g.checkTold(context.Background(), shardID, b.Candidate, bound); err != nil {
			return err
		}
	}
	if b.ReleaseDigest == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), admitReadTimeout)
	defer cancel()
	view, err := g.admissionView(ctx)
	if err != nil {
		return err
	}
	recorded, err := g.admissionReleases(ctx)
	if err != nil {
		return err
	}
	members := comparedMembers(view, recorded, system, g.self.ReplicaID, b.Candidate)
	if releaseDigest(candidateReleases(view, b.Candidate), members) != b.ReleaseDigest {
		return &StaleConfigurationError{ShardID: shardID, Admitted: b.ConfigChangeID, Current: system.ConfigChangeID, ReleasesChanged: true}
	}
	return nil
}

// ProposeBound runs propose, which proposes the add bound to b and returns
// once that add commits or is refused, or once its wait ends with the outcome
// unknown. When b is Required and shardID is the system shard, it holds this
// node's proposal lock from CheckConfigBinding through the add's outcome:
// go-quicraft accepts a configuration change only on the shard leader's host
// and refuses a second one while one is uncommitted, so no other add through
// this node commits between the recheck and this add's append. The next add
// then rechecks against the committed configuration and is refused as stale.
//
// propose returns a non-nil pending channel when the outcome is ambiguous (the
// add may still commit; go-quicraft does not cancel it). ProposeBound then
// returns propose's error at once but leaves the lock held until pending is
// closed or the Gate closes, so an add that commits late cannot pass a
// recheck made against the membership before it. A closed pending frees this
// node's lock and the add keeps its intents whatever the membership reads
// (an unreadable membership included), because go-quicraft checks the binding
// only at enqueue and the add can still commit. The intent goes by the Recorded rule once the candidate records a
// release, or by the Own and idle rule after this process restarts (its
// proposal queue is gone with it); see retireIntents.
// propose gets the Gate's stop channel, closed by Close: once it closes,
// propose gives up resolving the outcome (and closes pending), so nothing
// keeps proposing the add after the Gate is gone. Any other binding runs
// propose with no lock, no check and the closed Unfenced stop, and ignores
// pending.
//
// ctx bounds the wait for the proposal lock (an ambiguous add's fence can
// hold it for long): when ctx ends first ProposeBound returns ctx.Err()
// without running CheckConfigBinding, the intent claim or propose, and the
// lock's holder keeps it. An unfenced binding takes no lock and only skips
// propose when ctx has already ended.
// Unfenced is the stop a bound proposal gets when nothing fences it (no Gate,
// a binding that is not Required, another shard): already closed, so an
// ambiguous outcome is returned as is and nothing resolves it afterwards.
var Unfenced <-chan struct{} = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

func (g *Gate) ProposeBound(ctx context.Context, shardID uint64, b ConfigBinding, propose func(stop <-chan struct{}) (pending <-chan struct{}, err error)) error {
	if !b.Required || shardID != g.systemShard {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := propose(Unfenced)
		return err
	}
	if err := g.proposeMu.Lock(ctx); err != nil {
		return err
	}
	g.fenceMu.Lock()
	closed := g.fenceClosed
	g.fenceMu.Unlock()
	if closed {
		g.proposeMu.Unlock()
		return &ClosedError{ShardID: shardID}
	}
	if err := g.CheckConfigBinding(shardID, b); err != nil {
		g.proposeMu.Unlock()
		return err
	}
	// proposeMu serializes adds through this node only; a leader elected
	// while this add is in flight does not share it. The intent claim does:
	// see claimRelease.
	claimed, _, withdraw, err := g.claimRelease(b)
	if err != nil {
		g.proposeMu.Unlock()
		return err
	}
	pending, err := propose(g.fenceStop)
	if pending == nil {
		if err != nil {
			withdraw()
		}
		g.proposeMu.Unlock()
		return err
	}
	g.fenceMu.Lock()
	if g.fenceClosed {
		// The add may still commit and nothing resolves it now: its
		// intents stay claimed (no withdraw), and kept, so this process
		// never retires them by the idle rule.
		g.fenceMu.Unlock()
		g.keep(claimed)
		g.proposeMu.Unlock()
		return err
	}
	g.fenceWG.Add(1)
	g.fenceMu.Unlock()
	// Every resolved add keeps its intents: the add may still commit after
	// its resolution ends, so only the Recorded rule (its candidate records a
	// release) or the Own and idle rule after this process restarts retires
	// them. A committed add's intent goes by the Recorded rule, which ignores
	// kept.
	go func() {
		defer g.fenceWG.Done()
		defer g.proposeMu.Unlock()
		select {
		case <-pending:
			g.keep(claimed)
		case <-g.fenceStop:
		}
	}()
	return err
}

// claimRelease claims b's add in the system KV before it is proposed, so
// that two leaders in turn -- each holding only its own proposeMu -- cannot
// both admit non-adjacent candidates (0.58 and 0.60 into an all-0.59
// membership; go-quicraft compares no release, and no ConfigChangeID for
// change 0). It writes an intent for every release the candidate announced,
// then lists every intent and every recorded release linearizably: of two
// writers that each write first and list second, at least one sees the
// other's claim, so both may refuse (the caller admits again) but both can
// never pass. A recorded release of a committed member is checked too, which
// is what serializes the add against a member restart (EnforceRelease
// writes its record before it lists the intents). It refuses with
// *release.GapError when another candidate's intent, or a committed
// member's recorded release, is not adjacent to a candidate release, and
// with *StoreError when the KV fails; either way it withdraws what it
// wrote. On success created lists the intent keys this call wrote and
// withdraw deletes them: the caller runs it when the add was refused before
// it reached raft. An add that committed keeps
// its intent until the member's own release record replaces it
// (recordRelease). Before Start, with no KV, nothing is claimed.
func (g *Gate) claimRelease(b ConfigBinding) (claimed, created []string, withdraw func(), err error) {
	noop := func() {}
	stores := g.stores.Load()
	if stores == nil || len(b.CandidateReleases) == 0 {
		return nil, nil, noop, nil
	}
	kv := stores.kv
	ctx, cancel := context.WithTimeout(context.Background(), admitReadTimeout)
	defer cancel()
	withdraw = func() {
		ctx, cancel := context.WithTimeout(context.Background(), admitReadTimeout)
		defer cancel()
		for _, k := range created {
			if err := kv.Delete(ctx, k); err != nil {
				g.logger.Warn("feature gate: release intent not withdrawn", "key", k, "error", err)
			}
		}
	}
	refuse := func(err error) ([]string, []string, func(), error) {
		withdraw()
		return nil, nil, noop, err
	}
	// The claimant is this node's own replica ID, never 0: a gate that is
	// not a system member cannot claim.
	self, err := g.AdvertisedSelf()
	if err != nil {
		return refuse(err)
	}
	// Retire the intents a committed configuration change or a recorded
	// release has made obsolete before they are judged: an admission-only
	// gate (StartAdmission) runs no refresh loop, so without this a removed
	// claimant's intent, or this node's own intent left by a failed
	// withdraw, would refuse every later add until a restart. ProposeBound
	// holds proposeMu from before this claim until the add's outcome, so no
	// other add of this node sits between claim and outcome: the Own and
	// idle rule applies here too, and still skips the kept intents of
	// ambiguous adds of this process.
	keys, err := listReleases(ctx, kv)
	if err != nil {
		return refuse(err)
	}
	g.retireIntentsLocked(ctx, kv, self, parseReleases(keys), true)
	prefix := ReleaseIntentPrefix + url.PathEscape(b.Candidate) + "/"
	suffix := "/" + strconv.FormatUint(self.ReplicaID, 10) + "/" + strconv.FormatUint(b.ConfigChangeID, 10)
	for _, rel := range b.CandidateReleases {
		if rel == "" {
			// An empty release passes admission only on a development build and has no intent key.
			continue
		}
		key := prefix + rel + suffix
		ok, err := kv.PutIfAbsent(ctx, key, []byte(b.Candidate))
		if err != nil {
			return refuse(&StoreError{Op: "record release intent", Err: err})
		}
		// The proposal relies on the key whether this call wrote it or an
		// earlier attempt under the same configuration left it behind (a
		// failed withdrawal): both are claimed, only the new one is withdrawn.
		claimed = append(claimed, key)
		if ok {
			created = append(created, key)
		}
	}
	intents, err := listIntents(ctx, kv)
	if err != nil {
		return refuse(err)
	}
	keys, err = kv.ListAll(ctx, ReleasePrefix)
	if err != nil {
		return refuse(&StoreError{Op: "list releases", Err: err})
	}
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		return refuse(err)
	}
	recorded := parseReleases(keys)
	var others []committedMember
	var otherRels [][]string
	for _, in := range intents {
		if in.addr != b.Candidate {
			others = append(others, committedMember{addr: in.addr})
			otherRels = append(otherRels, []string{in.rel})
		}
	}
	for _, m := range committedMembers(system) {
		if m.addr != b.Candidate && len(recorded[m.id]) > 0 {
			others = append(others, m)
			otherRels = append(otherRels, recorded[m.id])
		}
	}
	for i, m := range others {
		for _, rel := range otherRels[i] {
			for _, candidate := range b.CandidateReleases {
				if !releasesAdjacent(rel, candidate) {
					g.logger.Warn("feature gate: refusing replica on a release gap to a claimed or recorded release",
						"address", b.Candidate,
						"peer_release", candidate,
						"member", m.addr,
						"member_release", rel)
					return refuse(&release.GapError{Channel: releaseChannel, Local: rel, Peer: candidate})
				}
			}
		}
	}
	return claimed, created, withdraw, nil
}

// releaseIntent is one parsed intent key.
type releaseIntent struct {
	key, addr, rel string
	// claimant is the replica ID of the leader that claimed the intent.
	claimant uint64
	// bound is the configuration change ID the claimed add is bound to.
	bound uint64
}

// listIntents lists every live release intent linearizably.
func listIntents(ctx context.Context, kv ActivationKV) ([]releaseIntent, error) {
	keys, err := kv.ListAll(ctx, ReleaseIntentPrefix)
	if err != nil {
		return nil, &StoreError{Op: "list release intents", Err: err}
	}
	return parseIntents(keys), nil
}

// parseIntents parses intent keys "{ReleaseIntentPrefix}{address,
// path-escaped}/{release}/{claimant replica ID}", skipping any it cannot,
// including a key without a valid (non-zero) claimant.
func parseIntents(keys []string) []releaseIntent {
	out := make([]releaseIntent, 0, len(keys))
	for _, k := range keys {
		rest, found := strings.CutPrefix(k, ReleaseIntentPrefix)
		escaped, tail, ok := strings.Cut(rest, "/")
		addr, err := url.PathUnescape(escaped)
		if !found || !ok || err != nil || addr == "" {
			continue
		}
		j := strings.LastIndex(tail, "/")
		if j <= 0 {
			continue
		}
		bound, err := strconv.ParseUint(tail[j+1:], 10, 64)
		if err != nil {
			continue
		}
		tail = tail[:j]
		i := strings.LastIndex(tail, "/")
		if i <= 0 {
			continue
		}
		rel := tail[:i]
		claimant, err := strconv.ParseUint(tail[i+1:], 10, 64)
		if err != nil || claimant == 0 {
			continue
		}
		out = append(out, releaseIntent{key: k, addr: addr, rel: rel, claimant: claimant, bound: bound})
	}
	return out
}

// AdmitReplicaAt is AdmitReplica that also returns the system-shard
// configuration the release check compared against, for the caller to bind
// the add to: it passes ConfigChangeID as the add's configChangeIndex, so
// go-quicraft refuses the add with ErrStaleConfigChange when another
// membership change committed after admission, and, because go-quicraft
// skips that comparison for index 0, it runs CheckConfigBinding itself
// before proposing, which also refuses when a compared member's release
// changed since admission (ReleaseDigest); on any of these refusals it
// admits again against the new membership and releases. Without that binding two concurrent adds of non-adjacent
// releases (0.58 and 0.60 into an all-0.59 cluster) both pass, since neither
// is yet a committed member the other must stay adjacent to.
//
// The binding is not Required when shardID is not the system shard (release
// admission is about system-shard membership; another group's configuration
// change index is a different counter) or when no membership was compared
// (the node itself).
//
// Every read of the admission ends with ctx, and after admitReadTimeout at
// the latest. An admission whose ctx has ended is refused with an error that
// wraps ctx's error, whatever its reads returned: its caller proposes nothing
// after its own deadline.
func (g *Gate) AdmitReplicaAt(ctx context.Context, shardID uint64, raftAddr string) (ConfigBinding, error) {
	if err := g.admitAttested(ctx, shardID, raftAddr); err != nil {
		return ConfigBinding{}, err
	}
	// The add that waits for this admission has a deadline, and each read is
	// a round to the system shard's leader, so reads that do not depend on
	// each other run together.
	binding, activated, err := g.admitReleaseListingActivations(ctx, shardID, raftAddr)
	if err != nil {
		return ConfigBinding{}, err
	}
	// A feature decided activated binds admission from the decision on,
	// through the whole committed round, not only once its activation
	// record lands: the round can outlast a member down at the decision.
	// The decisions are listed only now: after the activations, as in
	// boundFeatures, and after the release check, so a feature decided while
	// that check ran is in the ledger check below.
	bound, err := g.decidedAfter(ctx, activated)
	if err != nil {
		return ConfigBinding{}, err
	}
	view, err := g.checkTold(ctx, shardID, raftAddr, bound)
	if err != nil {
		return ConfigBinding{}, err
	}
	supports := g.Supports
	if g.unleased.Load() {
		// An admission-only gate keeps no cached view, so the candidate's
		// features are read from the stored records: those the ledger check
		// has just read, or, when it needed none, read here. Either way they
		// are read before the decisions are listed again below.
		if view == nil {
			viewCtx, cancel := context.WithTimeout(ctx, admitReadTimeout)
			view, err = g.admissionView(viewCtx)
			cancel()
			if err != nil {
				return ConfigBinding{}, err
			}
		}
		supports = func(addr string, f feature.Feature) bool {
			if g.Supports(addr, f) {
				return true
			}
			for _, rec := range view {
				if rec.Address == addr && slices.Contains(rec.Features, string(f)) {
					return true
				}
			}
			return false
		}
	}
	// A feature decided activated since that read binds this admission too:
	// a dedicated shard's add has no check after this one. Each passes the
	// ledger check there and the feature check below. The last list there
	// starts after every other read has ended. With no new decision it is
	// the only one.
	bound, err = g.decidedSince(ctx, shardID, raftAddr, bound)
	if err != nil {
		return ConfigBinding{}, err
	}
	for _, f := range g.features {
		if !g.Activated(f) && !slices.Contains(bound, f) && !g.decide(shardID, f, false) {
			continue
		}
		if !supports(raftAddr, f) {
			return ConfigBinding{}, &UnsupportedReplicaError{ShardID: shardID, Address: raftAddr, Feature: f}
		}
	}
	if err := ctx.Err(); err != nil {
		return ConfigBinding{}, fmt.Errorf("feature gate: admission of %s to shard %d: %w", raftAddr, shardID, err)
	}
	if shardID != g.systemShard {
		return ConfigBinding{}, nil
	}
	return binding, nil
}

// admitReleaseListingActivations runs admitRelease and lists the activated
// features beside it. A refusal of admitRelease is returned as it is, whatever
// the list answers, and ends the list. A list that fails does not end
// admitRelease, whose refusal comes first. Both end with ctx, and after
// admitReadTimeout at the latest. A gate with no admission store has no
// activations to list, so nil.
func (g *Gate) admitReleaseListingActivations(ctx context.Context, shardID uint64, raftAddr string) (ConfigBinding, []feature.Feature, error) {
	stores := g.stores.Load()
	if stores == nil {
		binding, err := g.admitRelease(ctx, shardID, raftAddr)
		return binding, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, admitReadTimeout)
	defer cancel()
	var (
		activated []feature.Feature
		listErr   error
		list      sync.WaitGroup
	)
	list.Go(func() { activated, listErr = ActivatedFeatures(ctx, stores.kv) })
	binding, err := g.admitRelease(ctx, shardID, raftAddr)
	if err != nil {
		cancel()
	}
	list.Wait()
	if err != nil {
		return ConfigBinding{}, nil, err
	}
	if listErr != nil {
		return ConfigBinding{}, nil, listErr
	}
	return binding, activated, nil
}

// admitRelease refuses the node at raftAddr when its live advertisement
// announces a release that is not adjacent (pkg/release.Adjacent) to this
// binary's release or to the release of EVERY other member in the view:
// admitting a 0.60 replica through a 0.59 member while a 0.58 member is
// still in the cluster would leave two non-adjacent releases side by side.
// It returns the *release.GapError with Channel "raft-membership" whose
// Local is the release of the first member the candidate is not adjacent
// to (this node first). A record with an empty ReleaseVersion is refused
// by a stamped binary, both as the candidate and as a member compared
// against; this node itself is never refused.
func (g *Gate) admitRelease(ctx context.Context, shardID uint64, raftAddr string) (ConfigBinding, error) {
	self, selfErr := g.AdvertisedSelf()
	if selfErr == nil && self.Address == raftAddr {
		return ConfigBinding{}, nil
	}
	// A restart changes a member's release without a configuration change,
	// so the cached view, refilled only as the watch and refresh catch up,
	// can hold a release the member no longer runs. Admission reads the
	// advertisements and recorded releases afresh, and refuses when it
	// cannot.
	ctx, cancel := context.WithTimeout(ctx, admitReadTimeout)
	defer cancel()
	view, err := g.admissionView(ctx)
	if err != nil {
		return ConfigBinding{}, err
	}
	// A candidate advertised from several sources may announce several
	// releases: each must be adjacent, or the verdict depends on which
	// record map order yields.
	refuse := func(err error, candidate, member, memberRelease string) (ConfigBinding, error) {
		g.logger.Warn("feature gate: refusing replica on a release gap",
			"address", raftAddr,
			"peer_release", candidate,
			"member", member,
			"member_release", memberRelease)
		return ConfigBinding{}, err
	}
	// The feature check that follows reads the watch-fed cache, which can
	// still hold an advertisement the store has expired, so a system-shard
	// candidate with nothing live is refused here rather than judged on
	// stale features. A non-system shard's candidate with nothing live is a
	// committed member, judged by features alone.
	if shardID == g.systemShard && !hasLiveRecord(view, raftAddr) {
		return refuse(&UnannouncedCandidateError{ShardID: shardID, Address: raftAddr}, "", "self", release.Version())
	}
	candidates := candidateReleases(view, raftAddr)
	if len(candidates) == 0 {
		// Nothing live announces a release: only a committed system-shard
		// member (whose release is on record) may be judged by features
		// alone. Any other address is unannounced, and refused.
		system, err := g.members.GroupMembership(g.systemShard)
		if err != nil {
			return ConfigBinding{}, err
		}
		if !slices.Contains(slices.Collect(maps.Values(system.Replicas)), raftAddr) &&
			!slices.Contains(slices.Collect(maps.Values(system.Witnesses)), raftAddr) {
			return refuse(&UnannouncedCandidateError{ShardID: shardID, Address: raftAddr}, "", "self", release.Version())
		}
		return ConfigBinding{}, nil
	}
	for _, candidate := range candidates {
		if err := release.Check(releaseChannel, candidate); err != nil {
			return refuse(err, candidate, "self", release.Version())
		}
	}
	// Compare only with committed system-shard members: a pre-membership
	// advertisement is another candidate, not a member it must stay
	// adjacent to. A member's releases are those its live advertisements
	// announce (every distinct one, when several sources disagree); an offline
	// member's are the releases it recorded, and with neither the candidate
	// is refused. The verdict holds only for this configuration and these
	// releases, so its change ID and release digest are returned to bind
	// the add to them (see AdmitReplicaAt).
	// The recorded releases are read after the advertisements, not beside
	// them: a member whose advertisement was gone from the view is compared
	// with what it has recorded by then, not with an older record.
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		return ConfigBinding{}, err
	}
	recorded, err := g.admissionReleases(ctx)
	if err != nil {
		return ConfigBinding{}, err
	}
	members := comparedMembers(view, recorded, system, g.self.ReplicaID, raftAddr)
	for _, m := range members {
		if !m.live && len(m.rels) == 0 {
			return refuse(&UnknownMemberReleaseError{ShardID: g.systemShard, ReplicaID: m.id, Address: m.addr}, candidates[0], m.addr, "")
		}
		for _, rel := range m.rels {
			for _, candidate := range candidates {
				if !releasesAdjacent(rel, candidate) {
					return refuse(&release.GapError{Channel: releaseChannel, Local: rel, Peer: candidate}, candidate, m.addr, rel)
				}
			}
		}
	}
	// Required even at ConfigChangeID 0: a bootstrapped membership before
	// its first change is a checked configuration, not the absence of one.
	return ConfigBinding{
		ConfigChangeID:    system.ConfigChangeID,
		Required:          true,
		Candidate:         raftAddr,
		ReleaseDigest:     releaseDigest(candidates, members),
		CandidateReleases: candidates,
	}, nil
}

// admitReadTimeout bounds admission's fresh read of the advertisements and
// recorded releases.
const admitReadTimeout = 10 * time.Second

// admissionStores are the stores a started gate reads at admission.
type admissionStores struct {
	kv      ActivationKV
	adverts []cluster.MembershipStore
}

// admissionView reads every advertisement store afresh, all of them together,
// keyed as view is. Before Start it has no stores and returns the cached view.
func (g *Gate) admissionView(ctx context.Context) (map[viewKey]cluster.Member, error) {
	stores := g.stores.Load()
	if stores == nil {
		return *g.view.Load(), nil
	}
	lists := make([][]cluster.Member, len(stores.adverts))
	reads, ctx := errgroup.WithContext(ctx)
	for i, store := range stores.adverts {
		reads.Go(func() error {
			members, err := store.ListMembers(ctx)
			if err != nil {
				return &StoreError{Op: "list advertisements", Err: err}
			}
			lists[i] = members
			return nil
		})
	}
	if err := reads.Wait(); err != nil {
		return nil, err
	}
	view := make(map[viewKey]cluster.Member)
	for i, members := range lists {
		for _, m := range members {
			view[viewKey{source: i, nodeID: m.NodeID}] = m
		}
	}
	return view, nil
}

// admissionReleases reads the recorded releases afresh. Before Start it
// has no store and returns the cached records.
func (g *Gate) admissionReleases(ctx context.Context) (map[uint64][]string, error) {
	stores := g.stores.Load()
	if stores == nil {
		return *g.releases.Load(), nil
	}
	keys, err := listReleases(ctx, stores.kv)
	if err != nil {
		return nil, err
	}
	return parseReleases(keys), nil
}

// committedMember is one replica or witness of a committed membership.
type committedMember struct {
	id   uint64
	addr string
}

// committedMembers lists the replicas, then the witnesses, of system, each
// in replica-ID order, so a refusal names the same member every time.
func committedMembers(system GroupMembership) []committedMember {
	members := make([]committedMember, 0, len(system.Replicas)+len(system.Witnesses))
	for _, group := range []map[uint64]string{system.Replicas, system.Witnesses} {
		for _, id := range slices.Sorted(maps.Keys(group)) {
			members = append(members, committedMember{id: id, addr: group[id]})
		}
	}
	return members
}

// liveRecords returns every advertisement in view from the member with
// replica ID id at addr, matched as supportingAddresses matches, in viewKey
// source order: when sources disagree, a caller weighs every record, not an
// arbitrary one.
func liveRecords(view map[viewKey]cluster.Member, id uint64, addr string) []cluster.Member {
	var keys []viewKey
	for k, rec := range view {
		if k.nodeID == id && rec.Address == addr {
			keys = append(keys, k)
		}
	}
	slices.SortFunc(keys, func(a, b viewKey) int { return cmp.Compare(a.source, b.source) })
	recs := make([]cluster.Member, len(keys))
	for i, k := range keys {
		recs[i] = view[k]
	}
	return recs
}

// announcedReleases returns the distinct releases recs announce, sorted; a
// record without a release contributes "".
func announcedReleases(recs []cluster.Member) []string {
	rels := make([]string, 0, len(recs))
	for _, rec := range recs {
		rels = append(rels, rec.ReleaseVersion)
	}
	slices.Sort(rels)
	return slices.Compact(rels)
}

// hasLiveRecord reports whether view holds any advertisement at raftAddr.
func hasLiveRecord(view map[viewKey]cluster.Member, raftAddr string) bool {
	for _, rec := range view {
		if rec.Address == raftAddr {
			return true
		}
	}
	return false
}

// candidateReleases returns every distinct release the live records at
// raftAddr announce, sorted.
func candidateReleases(view map[viewKey]cluster.Member, raftAddr string) []string {
	var recs []cluster.Member
	for _, rec := range view {
		if rec.Address == raftAddr {
			recs = append(recs, rec)
		}
	}
	return announcedReleases(recs)
}

// comparedMember is a committed system-shard member admission compares a
// candidate with, and the releases it compares: those its live records
// announce (live), else those it
// recorded.
type comparedMember struct {
	committedMember
	rels []string
	live bool
}

// comparedMembers returns, in replica-ID order, every committed member of
// system other than self and the candidate at raftAddr, with its releases.
func comparedMembers(view map[viewKey]cluster.Member, recorded map[uint64][]string, system GroupMembership, self uint64, raftAddr string) []comparedMember {
	var out []comparedMember
	for _, m := range committedMembers(system) {
		if m.id == self || m.addr == raftAddr {
			continue
		}
		if recs := liveRecords(view, m.id, m.addr); len(recs) > 0 {
			out = append(out, comparedMember{committedMember: m, rels: announcedReleases(recs), live: true})
			continue
		}
		rels := slices.Clone(recorded[m.id])
		slices.Sort(rels)
		out = append(out, comparedMember{committedMember: m, rels: slices.Compact(rels)})
	}
	slices.SortStableFunc(out, func(a, b comparedMember) int { return cmp.Compare(a.id, b.id) })
	return out
}

// releaseDigest is the canonical digest of the releases an admission
// compared: the candidate's, then each member's in replica-ID order. Any
// release a member gains or loses (a restart on another release) changes it.
func releaseDigest(candidates []string, members []comparedMember) string {
	var b strings.Builder
	b.WriteString("candidate=")
	b.WriteString(strings.Join(candidates, ","))
	for _, m := range members {
		fmt.Fprintf(&b, ";%d=%s", m.id, strings.Join(m.rels, ","))
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

// releasesAdjacent reports whether two announced releases may run side by
// side. As in release.Check, only this binary being a development build
// exempts a pair: on a released binary a development, empty or unparsable
// release is adjacent to nothing.
func releasesAdjacent(a, b string) bool {
	if release.Version() == release.Dev {
		return true
	}
	return release.Adjacent(a, b)
}

// releaseChannel names the cluster-membership channel in a
// *release.GapError.
const releaseChannel = "raft-membership"

// AdvertisedSelf returns what the local node advertises: its system-shard
// replica ID and the raft address the system shard has committed for it --
// the address other nodes match its record against.
func (g *Gate) AdvertisedSelf() (Self, error) {
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		return Self{}, err
	}
	addr, ok := system.Replicas[g.self.ReplicaID]
	if !ok {
		addr, ok = system.Witnesses[g.self.ReplicaID]
	}
	if !ok {
		return Self{}, &NotAMemberError{ReplicaID: g.self.ReplicaID, ShardID: g.systemShard}
	}
	return Self{ReplicaID: g.self.ReplicaID, Address: addr}, nil
}

// recordRelease records this node's release under ReleasePrefix once the
// system shard has committed it, removes any release an earlier binary
// recorded for it, and reloads the recorded releases of every member. It
// writes only when the record is missing or stale.
func (g *Gate) recordRelease(ctx context.Context, kv ActivationKV) error {
	self, err := g.AdvertisedSelf()
	if err != nil {
		return err
	}
	own := ReleasePrefix + strconv.FormatUint(self.ReplicaID, 10) + "/"
	key := own + release.Version()
	keys, err := listReleases(ctx, kv)
	if err != nil {
		return err
	}
	// The running release is persisted, accepted, before any other record
	// of this member (its provisional one included) is removed: a crash or a failed write between the two leaves
	// both on record, never neither, so the history a later restart checks
	// is never lost.
	recorded, stale := slices.Contains(keys, key), false
	if !recorded {
		if _, err := kv.PutIfAbsent(ctx, key, []byte(self.Address)); err != nil {
			return &StoreError{Op: "record release", Err: err}
		}
	}
	for _, k := range keys {
		if k == key || !strings.HasPrefix(k, own) {
			continue
		}
		stale = true
		if err := kv.Delete(ctx, k); err != nil {
			return &StoreError{Op: "delete release", Err: err}
		}
	}
	if !recorded || stale {
		if keys, err = listReleases(ctx, kv); err != nil {
			return err
		}
	}
	releases := parseReleases(keys)
	g.releases.Store(&releases)
	if g.unleased.Load() {
		joiner := AdvertisementPrefix + strconv.FormatUint(self.ReplicaID, 10)
		if err := kv.Delete(ctx, joiner); err != nil {
			g.logger.Debug("feature gate: joiner record not deleted", "key", joiner, "error", err)
		}
	}
	g.retireIntents(ctx, kv, self, releases)
	return nil
}

// retireIntents deletes a release intent by one of two rules. It is best
// effort; an intent left behind only keeps refusing non-adjacent adds and
// restarts, and the next record pass retries. recordRelease runs it after
// each record pass, and EnforceRelease before its restart check, once this
// node's release is on record. claimRelease runs retireIntentsLocked before
// each claim, under the proposeMu ProposeBound holds, so an admission-only
// gate (no record pass) retires them too.
//
//   - Recorded: its candidate is now a committed member with a release
//     record of its own (this node's, just written, included). The record
//     carries the claim from here on.
//   - Own and idle: its candidate is not a committed member, the claimant is
//     this node, and proposeMu is free (or held by the claim about to
//     start). ProposeBound holds proposeMu from before the claim until the
//     add's outcome, so a free proposeMu, or one held by a claim that has
//     not yet claimed, means this node has no add between claim and outcome
//     and the intent is left over from a crashed process or a failed
//     withdraw. proposeMu is held
//     across the listing and the deletes so no claim can start in between.
//     An intent kept for an ambiguous add of this process is skipped:
//     go-quicraft checks the binding only at enqueue and the add can still
//     commit, so it goes by the Recorded rule, or by this rule after this
//     process restarts (its proposal queue is gone with it).
//
// A system-shard configuration change ID past an intent's bound ID is not
// proof that the claimed add cannot commit: the ID is checked before the add
// is enqueued, not when it is applied, so another claimant's intent is kept
// until its candidate records a release or the claimant retires it.
//
// An add's candidate becomes a committed member when its add commits, so an
// intent whose add committed is only ever retired by the Recorded rule.
//
// retireIntents takes proposeMu with TryLock for the Own and idle rule; a
// caller that already holds it calls retireIntentsLocked.
func (g *Gate) retireIntents(ctx context.Context, kv ActivationKV, self Self, releases map[uint64][]string) {
	idle := g.proposeMu.TryLock()
	if idle {
		defer g.proposeMu.Unlock()
	}
	g.retireIntentsLocked(ctx, kv, self, releases, idle)
}

// retireIntentsLocked applies the rules of retireIntents; idle reports that
// the caller holds proposeMu exclusively with no add of this node between
// claim and outcome, which enables the Own and idle rule. Kept intents are
// skipped by that rule either way.
func (g *Gate) retireIntentsLocked(ctx context.Context, kv ActivationKV, self Self, releases map[uint64][]string, idle bool) {
	intents, err := listIntents(ctx, kv)
	if err != nil || len(intents) == 0 {
		return
	}
	recordedAddrs := map[string]bool{self.Address: true}
	var memberAddrs map[string]bool
	var memberIDs map[uint64]bool
	if system, err := g.members.GroupMembership(g.systemShard); err == nil {
		memberAddrs = make(map[string]bool)
		memberIDs = make(map[uint64]bool)
		for _, m := range committedMembers(system) {
			memberAddrs[m.addr] = true
			memberIDs[m.id] = true
			if len(releases[m.id]) > 0 {
				recordedAddrs[m.addr] = true
			}
		}
	}
	for _, in := range intents {
		recorded := recordedAddrs[in.addr]
		retire := recorded
		if !retire && memberAddrs != nil && !memberAddrs[in.addr] {
			// A claimant that is no longer a committed member was removed by
			// a committed configuration change, the replicated fence: no
			// proposal of the old claimant commits after it, so its add
			// that never committed never will, and any node retires the
			// intent. A live claimant's intent keeps the claimant-only
			// idle rule; no intent expires on time.
			removed := !memberIDs[in.claimant]
			retire = removed || (in.claimant == self.ReplicaID && idle && !g.isKept(in.key))
		}
		if !retire {
			continue
		}
		if err := kv.Delete(ctx, in.key); err != nil {
			g.logger.Debug("feature gate: release intent not retired", "key", in.key, "error", err)
			continue
		}
		g.unkeep(in.key)
	}
}

// keep marks intent keys of an ambiguous add as kept.
func (g *Gate) keep(keys []string) {
	if len(keys) == 0 {
		return
	}
	g.keptMu.Lock()
	defer g.keptMu.Unlock()
	if g.kept == nil {
		g.kept = make(map[string]bool)
	}
	for _, k := range keys {
		g.kept[k] = true
	}
}

// isKept reports whether key is the intent of an ambiguous add of this process.
func (g *Gate) isKept(key string) bool {
	g.keptMu.Lock()
	defer g.keptMu.Unlock()
	return g.kept[key]
}

// unkeep forgets a kept intent key once its intent is retired.
func (g *Gate) unkeep(key string) {
	g.keptMu.Lock()
	defer g.keptMu.Unlock()
	delete(g.kept, key)
}

// parseReleases maps each replica ID to the releases recorded for it by
// release record keys "{ReleasePrefix}{replicaID}/{release}".
// listReleases lists the release history from applied state, or through the
// leader on a replica without readable applied state (a witness).
func listReleases(ctx context.Context, kv ActivationKV) ([]string, error) {
	keys, err := kv.ListStale(ctx, ReleasePrefix)
	if err != nil {
		if keys, err = kv.ListAll(ctx, ReleasePrefix); err != nil {
			return nil, &StoreError{Op: "list releases", Err: err}
		}
	}
	return keys, nil
}

func parseReleases(keys []string) map[uint64][]string {
	releases := make(map[uint64][]string, len(keys))
	for _, k := range keys {
		id, rel, _, ok := parseReleaseKey(k)
		if !ok {
			continue
		}
		releases[id] = append(releases[id], rel)
	}
	return releases
}

// releasePendingSuffix marks a provisional release record: one a restart
// writes before its gap check and that only a passed check makes accepted
// (see EnforceRelease).
const releasePendingSuffix = "/pending"

// parseReleaseKey reads a release record key: the member's replica ID, its
// release, and whether the record is provisional. A release holds no "/".
func parseReleaseKey(k string) (id uint64, rel string, pending bool, ok bool) {
	rest, found := strings.CutPrefix(k, ReleasePrefix)
	if !found {
		return 0, "", false, false
	}
	rest, pending = strings.CutSuffix(rest, releasePendingSuffix)
	idText, rel, found := strings.Cut(rest, "/")
	id, err := strconv.ParseUint(idText, 10, 64)
	if !found || err != nil || rel == "" || strings.Contains(rel, "/") {
		return 0, "", false, false
	}
	return id, rel, pending, true
}

// acceptedReleases is parseReleases for one member's accepted records only.
func acceptedReleases(keys []string, member uint64) []string {
	var rels []string
	for _, k := range keys {
		if id, rel, pending, ok := parseReleaseKey(k); ok && !pending && id == member {
			rels = append(rels, rel)
		}
	}
	return rels
}

// checkRestartRelease refuses, with the *release.GapError admission
// returns (Channel "raft-membership", Local this binary's release, Peer the
// member's), to start this node when it is already a committed system-shard
// member and its binary's release is not adjacent to the release of every
// committed member, or to the release this node itself last recorded.
// Admission judges a node only when it is added; a member restarting its
// data directory on a new binary -- 0.58 to 0.60 in an all-0.59 cluster, an
// upgrade that skips a release -- is judged here, before it records its
// release or serves. Another member's release is its live advertisement's,
// else the releases it recorded under ReleasePrefix (provisional records
// included); this node's is every release it recorded as accepted or still
// advertises, never its own provisional records; a live record without a release
// is a gap. A member with neither is skipped: a cold restart of a cluster
// whose members have not recorded a release yet must still come up. A node
// that is not yet a member is left to admission. A membership or recorded
// release history this node cannot read refuses the start (a *StoreError
// for the history) rather than reading as no history: Start is retried, and
// a skipped-release restart must not pass on a transient read failure and
// then replace the release it last recorded.
func (g *Gate) checkRestartRelease(ctx context.Context, kv ActivationKV) error {
	if _, err := g.AdvertisedSelf(); err != nil {
		var notMember *NotAMemberError
		if errors.As(err, &notMember) {
			return nil
		}
		return err
	}
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		return err
	}
	// A replica without readable applied state (a witness) reads the
	// history through the leader instead.
	keys, err := listReleases(ctx, kv)
	if err != nil {
		return err
	}
	recorded := parseReleases(keys)
	view := *g.view.Load()
	own := release.Version()
	// Every live admission intent is a release about to join: a restart
	// must stay adjacent to it as to a member. The list is linearizable,
	// read after EnforceRelease wrote this node's record (see
	// claimRelease).
	intents, err := listIntents(ctx, kv)
	if err != nil {
		return err
	}
	for _, in := range intents {
		if !releasesAdjacent(own, in.rel) {
			g.logger.Error("feature gate: refusing to start on a release gap to an admitted candidate",
				"release", own,
				"candidate", in.addr,
				"candidate_release", in.rel)
			return &release.GapError{Channel: releaseChannel, Local: own, Peer: in.rel}
		}
	}
	for _, m := range committedMembers(system) {
		rels := recorded[m.id]
		// Every release any live record announces is checked: sources
		// that disagree must not be settled by map order.
		recs := liveRecords(view, m.id, m.addr)
		live := announcedReleases(recs)
		if m.id == g.self.ReplicaID {
			// This node's own accepted record is the release its data
			// directory last ran: the upgrade itself must be to an
			// adjacent release. Its provisional records are attempts
			// that never passed this check (a refused binary whose
			// record was not withdrawn): they are not its history, so
			// the previous binary still restarts.
			rels = append(acceptedReleases(keys, m.id), live...)
		} else if len(recs) > 0 {
			rels = live
		}
		for _, rel := range rels {
			if !releasesAdjacent(own, rel) {
				g.logger.Error("feature gate: refusing to start on a release gap to a member",
					"release", own,
					"member", m.addr,
					"member_release", rel)
				return &release.GapError{Channel: releaseChannel, Local: own, Peer: rel}
			}
		}
	}
	return nil
}

// Activated reports whether feature has been activated cluster-wide.
func (g *Gate) Activated(feature feature.Feature) bool {
	flag, ok := g.activated[feature]
	return ok && flag.Load()
}

// WaitActivated returns nil once every named feature is activated, at once if
// they already are. It returns the *UnsupportedFeatureError as soon as the
// gate refuses an activated feature this binary lacks (see Refusal), a
// *ConfigError at once for a feature this binary does not implement, and a
// *NotActivatedError naming the features still inactive when ctx ends. A gate
// whose Start was never called ends with ctx. It starts no goroutine and does
// not poll: it waits on the gate's change signal.
func (g *Gate) WaitActivated(ctx context.Context, features ...feature.Feature) error {
	for _, f := range features {
		if _, ok := g.activated[f]; !ok {
			return &ConfigError{Field: "feature"}
		}
	}
	for {
		// Take the signal before checking, so a change after the check
		// closes the channel this wait selects on.
		changed := g.changeSignal()
		if r := g.refusal.Load(); r != nil {
			return r
		}
		var missing []feature.Feature
		for _, f := range features {
			if !g.activated[f].Load() {
				missing = append(missing, f)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return &NotActivatedError{Missing: missing, Cause: ctx.Err()}
		}
	}
}

// awaitRecheck is how often AwaitActivation looks again for a member that
// cannot run the feature: such a member's record can arrive during the wait.
const awaitRecheck = 250 * time.Millisecond

// AwaitActivation waits for f, as WaitActivated does, but only while its
// activation is pending. It returns true once f is active, and false without
// waiting any longer when the cluster is known not to activate it now: a
// committed member's live record does not name f, a member withdrew f to roll
// back, or this gate only admits releases and activates nothing. A member
// with no live record, and a decision that cannot be read, are not known and
// keep the wait going. When ctx ends first it returns *NotActivatedError,
// which unwraps to the context's error.
func (g *Gate) AwaitActivation(ctx context.Context, f feature.Feature) (bool, error) {
	for {
		if !g.Activated(f) && g.activationBlocked(ctx, f) {
			return false, nil
		}
		step, cancel := context.WithTimeout(ctx, awaitRecheck)
		err := g.WaitActivated(step, f)
		cancel()
		if err == nil {
			return true, nil
		}
		var pending *NotActivatedError
		if !errors.As(err, &pending) {
			return false, err
		}
		if cause := ctx.Err(); cause != nil {
			return false, &NotActivatedError{Missing: pending.Missing, Cause: cause}
		}
	}
}

// activationBlocked reports whether f is known not to activate while the
// cluster stays as it is; see AwaitActivation.
func (g *Gate) activationBlocked(ctx context.Context, f feature.Feature) bool {
	if g.unleased.Load() {
		return true
	}
	if system, err := g.members.GroupMembership(g.systemShard); err == nil {
		view := *g.view.Load()
		for _, m := range committedMembers(system) {
			recs := liveRecords(view, m.id, m.addr)
			names := func(rec cluster.Member) bool { return slices.Contains(rec.Features, string(f)) }
			if m.id != g.self.ReplicaID && len(recs) > 0 && !slices.ContainsFunc(recs, names) {
				return true
			}
		}
	}
	stores := g.stores.Load()
	if stores == nil {
		return false
	}
	rec, _, err := readDecision(ctx, stores.kv, f)
	return err == nil && rec.State == DecisionWithdrawn
}

// changeSignal returns the channel the next activation change closes.
func (g *Gate) changeSignal() <-chan struct{} {
	g.changeMu.Lock()
	defer g.changeMu.Unlock()
	if g.changed == nil {
		g.changed = make(chan struct{})
	}
	return g.changed
}

// signalChange wakes every WaitActivated: it closes the current change channel
// and replaces it. Called only when a flag flips or the refusal is stored.
func (g *Gate) signalChange() {
	g.changeMu.Lock()
	defer g.changeMu.Unlock()
	if g.changed != nil {
		close(g.changed)
	}
	g.changed = make(chan struct{})
}

// CheckActivated reads the activated features and refuses with
// *UnsupportedFeatureError when the cluster has activated one this binary
// does not implement; otherwise it marks every activated feature enabled.
// It is the startup check that makes a downgrade impossible.
//
// An activation record is trusted as system-store state: it is written only
// by a node's gate, with PutIfAbsent, once every system-shard member
// advertises the feature, and the system namespace it lives in is writable
// only by a principal that can already rewrite any replicated system record.
// The recorded activated_by is kept for audit, not re-verified: whether it
// was a member when it wrote the record is not knowable from state that
// survives the membership change.
//
// It also refuses a feature this binary lacks whose decision record reads
// activated (DecisionPrefix) while no activation key exists yet: the
// committed-acknowledgement round (CommittedPrefix) waits for this member,
// and an older binary must not join it. A supported feature with such a
// decision is committed and acknowledged by the gate's activation pass and
// enabled once the round completes.
func (g *Gate) CheckActivated(ctx context.Context, kv ActivationKV) error {
	features, err := ActivatedFeatures(ctx, kv)
	if err != nil {
		return err
	}
	if err := decidedUnsupportedIn(ctx, kv, g.features); err != nil {
		var refusal *UnsupportedFeatureError
		if errors.As(err, &refusal) {
			g.refusal.Store(refusal)
			g.signalChange()
		}
		return err
	}
	if err := g.adopt(features); err != nil {
		return err
	}
	g.loaded.Store(true)
	return nil
}

// adoptApplied marks enabled every activated feature whose record this
// node's replica has already applied. It needs no leader and no quorum, so a
// node learns of an activation as soon as it applies the record -- in
// particular before it takes over a shard's leadership -- rather than at the
// next linearizable refresh that gets through. A local read can lag the
// cluster but never run ahead of it, and activation is permanent, so what it
// finds is activated. It leaves ActivationsLoaded alone: what it does not
// find may yet be activated.
func (g *Gate) adoptApplied(ctx context.Context, kv ActivationKV) {
	keys, err := kv.ListStale(ctx, ActivationPrefix)
	if err != nil {
		g.logger.Debug("feature gate: applied activations unreadable; relying on refresh", "error", err)
		return
	}
	if err := g.adopt(activationFeatures(keys)); err != nil {
		g.logger.Error("feature gate: activation refresh failed", "error", err)
	}
}

// adopt marks every feature in features enabled, and refuses with
// *UnsupportedFeatureError -- kept for Refusal -- at one this binary does
// not implement. It logs each feature it is first to enable, so every node
// logs each activation exactly once whichever path learns of it: activate,
// a linearizable refresh, or a replica's applied record read while its
// leader is unreachable. A feature is recorded in the activation ledger
// before it is enabled; a ledger that cannot be written leaves it disabled
// and returns the *LedgerError, and the next refresh tries again.
func (g *Gate) adopt(features []feature.Feature) error {
	for _, f := range features {
		flag, ok := g.activated[f]
		if !ok {
			refusal := &UnsupportedFeatureError{Feature: f}
			g.refusal.Store(refusal)
			g.signalChange()
			return refusal
		}
		if flag.Load() {
			continue
		}
		if err := g.recordLedger(f); err != nil {
			return err
		}
		if flag.CompareAndSwap(false, true) {
			g.signalChange()
			g.logger.Info("feature gate: feature activation observed", "feature", string(f))
		}
	}
	return nil
}

// recordLedger records f as committed in the activation ledger under the
// gate's LedgerDir; see LedgerFile. A gate without one records nothing.
func (g *Gate) recordLedger(f feature.Feature) error {
	if g.ledgerDir == "" {
		return nil
	}
	g.ledgerMu.Lock()
	defer g.ledgerMu.Unlock()
	return RecordCommitted(g.ledgerDir, f)
}

// recordPrepared writes f to this node's ledger as prepared, durably. A
// prepared entry refuses no binary (see LedgerFile).
func (g *Gate) recordPrepared(f feature.Feature) error {
	if g.ledgerDir == "" {
		return nil
	}
	g.ledgerMu.Lock()
	defer g.ledgerMu.Unlock()
	return RecordPrepared(g.ledgerDir, f)
}

// ActivationsLoaded reports whether CheckActivated has read the cluster's
// activations, so that Activated's false means "not activated" rather than
// "not read yet". A read that found a feature this binary lacks leaves it
// false: this node must not serve at all.
func (g *Gate) ActivationsLoaded() bool {
	return g.loaded.Load()
}

// Refusal returns the *UnsupportedFeatureError CheckActivated found -- the
// cluster has activated a feature this binary lacks -- or the
// *release.GapError Start refused a restart with -- this committed member's
// binary is not adjacent to a member's release or the release it last ran
// -- or nil. Either way this node must not serve: a composer that cannot
// refuse to start reports it as a degraded node.
func (g *Gate) Refusal() error {
	if r := g.refusal.Load(); r != nil {
		return r
	}
	if r := g.releaseRefusal.Load(); r != nil {
		return r
	}
	return nil
}

// ActivatedFeatures lists the features the cluster has activated.
func ActivatedFeatures(ctx context.Context, kv ActivationLister) ([]feature.Feature, error) {
	keys, err := kv.ListAll(ctx, ActivationPrefix)
	if err != nil {
		return nil, &StoreError{Op: "list activations", Err: err}
	}
	return activationFeatures(keys), nil
}

// RecordedFeatures returns, sorted and without duplicates, the features any
// node has recorded in its ledger ahead of their activation (RecordedPrefix).
// A gate writes its own record before it reads the advertised candidates
// for an activation, so an enrolling member that reads these after
// committing a joiner's advertisement either sees every feature that could
// still activate without waiting for that joiner, or the activating gate
// sees the joiner and waits for it to be told (candidatesTold).
func RecordedFeatures(ctx context.Context, kv ActivationLister) ([]feature.Feature, error) {
	keys, err := kv.ListAll(ctx, RecordedPrefix)
	if err != nil {
		return nil, &StoreError{Op: "list ledger records", Err: err}
	}
	var out []feature.Feature
	for _, k := range keys {
		name, _, ok := strings.Cut(strings.TrimPrefix(k, RecordedPrefix), "/")
		if !ok || name == "" {
			continue
		}
		if f := feature.Feature(name); !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	slices.Sort(out)
	return out, nil
}

// activationFeatures returns the features named by activation record keys.
func activationFeatures(keys []string) []feature.Feature {
	features := make([]feature.Feature, 0, len(keys))
	for _, k := range keys {
		if name := strings.TrimPrefix(k, ActivationPrefix); name != "" && name != k {
			features = append(features, feature.Feature(name))
		}
	}
	return features
}

// recordedKey is member id's announcement that its ledger records f.
func recordedKey(f feature.Feature, id uint64) string {
	return RecordedPrefix + string(f) + "/" + strconv.FormatUint(id, 10)
}

// committedKey is member id's acknowledgement that its ledger holds f as
// committed.
func committedKey(f feature.Feature, id uint64) string {
	return CommittedPrefix + string(f) + "/" + strconv.FormatUint(id, 10)
}

// toldKey is the key RecordTold writes for the joiner with replica id.
func toldKey(f feature.Feature, id uint64) string {
	return ToldPrefix + string(f) + "/" + strconv.FormatUint(id, 10)
}

// TellKV is the write side RecordTold needs.
type TellKV interface {
	Put(ctx context.Context, key string, value []byte) error
}

// RecordTold records that the joiner with replicaID was told, in its
// enrolment reply, that the cluster had activated features. The signing
// member writes it after it reads the activations and before it replies,
// so a candidate whose reply predates an activation has no key for it and
// AdmitReplicaAt refuses it.
func RecordTold(ctx context.Context, kv TellKV, replicaID uint64, features []feature.Feature) error {
	for _, f := range features {
		if err := kv.Put(ctx, toldKey(f, replicaID), nil); err != nil {
			return &StoreError{Op: "record told activation", Err: err}
		}
	}
	return nil
}

// errNoAdmissionStore reports a gate asked to admit after an activation
// before it was started with a store to read the candidate's records from.
var errNoAdmissionStore = errors.New("feature gate: not started with an activation store")

// candidateIDs lists the replica ids the live advertisements and the
// system-shard membership give raftAddr.
func candidateIDs(view map[viewKey]cluster.Member, system GroupMembership, raftAddr string) []uint64 {
	var ids []uint64
	for _, m := range view {
		if m.Address == raftAddr && !slices.Contains(ids, m.NodeID) {
			ids = append(ids, m.NodeID)
		}
	}
	for _, set := range []map[uint64]string{system.Replicas, system.Witnesses} {
		for id, addr := range set {
			if addr == raftAddr && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// ledgerRecords lists the keys that say which node recorded a feature in its
// ledger (its gate's RecordedPrefix key) or was told of it at enrolment
// (ToldPrefix), for every feature in two reads that run together.
func ledgerRecords(ctx context.Context, kv ActivationKV) (map[string]struct{}, error) {
	var recorded, told []string
	reads, ctx := errgroup.WithContext(ctx)
	reads.Go(func() (err error) {
		if recorded, err = kv.ListAll(ctx, RecordedPrefix); err != nil {
			return &StoreError{Op: "list recorded activations", Err: err}
		}
		return nil
	})
	reads.Go(func() (err error) {
		if told, err = kv.ListAll(ctx, ToldPrefix); err != nil {
			return &StoreError{Op: "list told activations", Err: err}
		}
		return nil
	})
	if err := reads.Wait(); err != nil {
		return nil, err
	}
	records := make(map[string]struct{}, len(recorded)+len(told))
	for _, keys := range [][]string{recorded, told} {
		for _, key := range keys {
			records[key] = struct{}{}
		}
	}
	return records, nil
}

// hasLedgerRecord reports whether records, from ledgerRecords, say that one
// of ids recorded f or was told of it.
func hasLedgerRecord(records map[string]struct{}, f feature.Feature, ids []uint64) bool {
	for _, id := range ids {
		if _, ok := records[recordedKey(f, id)]; ok {
			return true
		}
		if _, ok := records[toldKey(f, id)]; ok {
			return true
		}
	}
	return false
}

// checkTold refuses, with *UntoldCandidateError, a candidate that neither
// recorded nor was told of a feature the cluster has activated: its
// enrolment reply predates the activation, so it could replay an entry
// that needs the feature before its gate writes its ledger. bound is
// boundFeatures, read from the store, not the cache, so an activation that
// has just committed is seen. It returns the advertisements it read, nil when
// it needed none. Its reads end with ctx, and after admitReadTimeout at the
// latest.
//
// The advertisements and the ledger records are read together: the first only
// say which replica ids the candidate has, and a record that lands between
// the two reads and is missed refuses the candidate, never admits it.
func (g *Gate) checkTold(ctx context.Context, shardID uint64, raftAddr string, bound []feature.Feature) (map[viewKey]cluster.Member, error) {
	if self, err := g.AdvertisedSelf(); err == nil && self.Address == raftAddr {
		return nil, nil
	}
	stores := g.stores.Load()
	if stores == nil {
		for _, f := range g.features {
			if g.Activated(f) {
				return nil, &StoreError{Op: "list told activations", Err: errNoAdmissionStore}
			}
		}
		return nil, nil
	}
	if len(bound) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, admitReadTimeout)
	defer cancel()
	var (
		view    map[viewKey]cluster.Member
		records map[string]struct{}
	)
	reads, ctx := errgroup.WithContext(ctx)
	reads.Go(func() (err error) {
		view, err = g.admissionView(ctx)
		return err
	})
	reads.Go(func() (err error) {
		records, err = ledgerRecords(ctx, stores.kv)
		return err
	})
	if err := reads.Wait(); err != nil {
		return nil, err
	}
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		return nil, err
	}
	ids := candidateIDs(view, system, raftAddr)
	for _, f := range bound {
		if !hasLedgerRecord(records, f, ids) {
			g.logger.Warn("feature gate: refusing a candidate not told of an activation",
				"address", raftAddr, "feature", string(f))
			return nil, &UntoldCandidateError{ShardID: shardID, Address: raftAddr, Feature: f}
		}
	}
	return view, nil
}

// CheckActivated refuses with *UnsupportedFeatureError when the cluster
// has activated a feature this binary does not implement. It is the check
// a node that runs no Gate -- one whose groups cannot hold another binary --
// still makes at startup. A feature whose decision record reads activated
// counts as activated here even before its committed-acknowledgement round
// completes (CommittedPrefix): the round waits for every member, so a
// member restarting on a binary without the feature is refused before it
// could rejoin.
func CheckActivated(ctx context.Context, kv ActivationKV) error {
	features, err := ActivatedFeatures(ctx, kv)
	if err != nil {
		return err
	}
	for _, f := range features {
		if !slices.Contains(supported, f) {
			return &UnsupportedFeatureError{Feature: f}
		}
	}
	return decidedUnsupported(ctx, kv)
}

// decidedUnsupported returns *UnsupportedFeatureError for the first
// feature, in key order, that this binary does not implement and whose
// decision record reads activated, a *StoreError or
// *DecisionUnreadableError when such a record cannot be read, and nil
// otherwise. A withdrawn or open decision refuses nothing.
func decidedUnsupported(ctx context.Context, kv ActivationKV) error {
	return decidedUnsupportedIn(ctx, kv, supported)
}

// decidedUnsupportedIn is decidedUnsupported for a binary that implements
// features: a Gate passes the snapshot it was built with.
func decidedUnsupportedIn(ctx context.Context, kv ActivationKV, features []feature.Feature) error {
	keys, err := kv.ListAll(ctx, DecisionPrefix)
	if err != nil {
		return &StoreError{Op: "list decisions", Err: err}
	}
	for _, key := range keys {
		// A key outside DecisionPrefix is no decision record, whatever a
		// store lists for the prefix.
		name, ok := strings.CutPrefix(key, DecisionPrefix)
		f := feature.Feature(name)
		if !ok || f == "" || slices.Contains(features, f) {
			continue
		}
		rec, _, err := readDecisionValue(ctx, kv, f)
		if err != nil {
			return err
		}
		if rec.State == DecisionActivated {
			return &UnsupportedFeatureError{Feature: f}
		}
	}
	return nil
}

// boundFeatures returns the features that bind admission: those with an
// activation record, and those whose decision record is DecisionActivated
// though their activation record has not landed. Only the second kind needs
// its decision read, so the reads do not grow with the activated features.
// An unreadable decision is an error, never a feature left out. A gate with
// no admission store has read neither, so nil. The reads end with ctx, and
// after admitReadTimeout at the latest.
func (g *Gate) boundFeatures(ctx context.Context) ([]feature.Feature, error) {
	stores := g.stores.Load()
	if stores == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, admitReadTimeout)
	defer cancel()
	// The activations are listed first: one that lands after this list
	// still has its decision in the next.
	activated, err := ActivatedFeatures(ctx, stores.kv)
	if err != nil {
		return nil, err
	}
	return withDecided(ctx, stores.kv, activated)
}

// decidedAfter returns activated, the features listed with an activation
// record, and those whose decision record is DecisionActivated. It lists the
// decisions once; its reads end with ctx, and after admitReadTimeout at the
// latest. A gate with no admission store reads nothing and returns activated.
func (g *Gate) decidedAfter(ctx context.Context, activated []feature.Feature) ([]feature.Feature, error) {
	stores := g.stores.Load()
	if stores == nil {
		return activated, nil
	}
	ctx, cancel := context.WithTimeout(ctx, admitReadTimeout)
	defer cancel()
	return withDecided(ctx, stores.kv, activated)
}

// decidedSince returns bound, from an earlier decidedAfter that passed
// checkTold, and the features whose decision record has become
// DecisionActivated since, each checked with checkTold here. A decision can
// land during that check too, so it lists the decisions again after each one,
// until a list adds no feature. That list is the last: every feature it binds
// has passed checkTold, and one decided after it binds the next admission.
// The lists and checks end with ctx and share one admitReadTimeout, and an
// admission that outlasts either is refused.
//
// Each list reads only the decisions of features not in bound, so a feature
// whose decision was withdrawn or open is read again. A gate with no
// admission store reads nothing and returns bound.
func (g *Gate) decidedSince(ctx context.Context, shardID uint64, raftAddr string, bound []feature.Feature) ([]feature.Feature, error) {
	stores := g.stores.Load()
	if stores == nil {
		return bound, nil
	}
	ctx, cancel := context.WithTimeout(ctx, admitReadTimeout)
	defer cancel()
	for {
		now, err := withDecided(ctx, stores.kv, bound)
		if err != nil {
			return nil, err
		}
		if len(now) == len(bound) {
			return bound, nil
		}
		if _, err := g.checkTold(ctx, shardID, raftAddr, now[len(bound):]); err != nil {
			return nil, err
		}
		bound = now
	}
}

// withDecided returns bound and every feature not in it whose decision record
// is DecisionActivated. It reads the decisions it needs together.
func withDecided(ctx context.Context, kv ActivationKV, bound []feature.Feature) ([]feature.Feature, error) {
	keys, err := kv.ListAll(ctx, DecisionPrefix)
	if err != nil {
		return nil, &StoreError{Op: "list decisions", Err: err}
	}
	var unbound []feature.Feature
	for _, key := range keys {
		name, ok := strings.CutPrefix(key, DecisionPrefix)
		if f := feature.Feature(name); ok && name != "" && !slices.Contains(bound, f) {
			unbound = append(unbound, f)
		}
	}
	decisions := make([]DecisionRecord, len(unbound))
	reads, ctx := errgroup.WithContext(ctx)
	for i, f := range unbound {
		reads.Go(func() (err error) {
			decisions[i], _, err = readDecisionValue(ctx, kv, f)
			return err
		})
	}
	if err := reads.Wait(); err != nil {
		return nil, err
	}
	for i, f := range unbound {
		if decisions[i].State == DecisionActivated {
			bound = append(bound, f)
		}
	}
	return bound, nil
}

// activationRecord is the value stored under an activation key.
type activationRecord struct {
	Feature   feature.Feature `json:"feature"`
	ReplicaID uint64          `json:"activated_by"`
}

// DecisionState is the outcome a feature's decision record holds.
type DecisionState string

const (
	// DecisionActivated commits the feature's activation: every member
	// moves its ledger entry to committed and enables the feature.
	DecisionActivated DecisionState = "activated"
	// DecisionWithdrawn ends the feature's activation without committing
	// it: every member drops its prepared entry and never enables it.
	DecisionWithdrawn DecisionState = "withdrawn"
	// DecisionOpen is a withdrawal the auto-clear has lifted: no decision
	// stands, and the activation may run again at the record's Epoch.
	DecisionOpen DecisionState = "open"
)

// DecisionRecord is the value stored under a feature's decision key
// (DecisionPrefix). The first record stored is the decision; see
// DecisionPrefix for how it is rewritten.
type DecisionRecord struct {
	Feature feature.Feature `json:"feature"`
	State   DecisionState   `json:"state"`
	// ReplicaID is the system-shard replica whose write won.
	ReplicaID uint64 `json:"decided_by"`
	// WithdrawnBy lists the system-shard replicas that withdrew the
	// feature, in the order they did, while State is DecisionWithdrawn.
	WithdrawnBy []uint64 `json:"withdrawn_by,omitempty"`
	// Epoch counts the withdrawals the auto-clear has lifted: a decision
	// made from an open record carries its Epoch.
	Epoch uint64 `json:"epoch,omitempty"`
}

// DecisionUnreadableError reports a decision record that does not decode
// to a known state for its feature. The gate neither commits nor enables
// the feature while it stands.
type DecisionUnreadableError struct {
	// Feature is the decided feature.
	Feature feature.Feature
	// Err is the decode failure, or nil for an unknown state or feature.
	Err error
}

func (e *DecisionUnreadableError) Error() string {
	msg := "featuregate: decision record of feature " + string(e.Feature) + " is unreadable"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *DecisionUnreadableError) Unwrap() error { return e.Err }

// decisionKey is the decision record key of f.
func decisionKey(f feature.Feature) string { return DecisionPrefix + string(f) }

// decodeDecision decodes the decision record of f.
func decodeDecision(f feature.Feature, value []byte) (DecisionRecord, error) {
	var rec DecisionRecord
	if err := json.Unmarshal(value, &rec); err != nil {
		return DecisionRecord{}, &DecisionUnreadableError{Feature: f, Err: err}
	}
	if rec.Feature != f || (rec.State != DecisionActivated && rec.State != DecisionWithdrawn && rec.State != DecisionOpen) {
		return DecisionRecord{}, &DecisionUnreadableError{Feature: f}
	}
	return rec, nil
}

// decideActivated proposes the activated decision for f by create-if-
// absent, or by compare-and-swap from an open record (at its Epoch), and
// returns the decision that stands: this node's when its write stored it,
// otherwise the one an earlier writer stored, read back linearizably.
// Concurrent callers on any members all return the same record.
func (g *Gate) decideActivated(ctx context.Context, kv ActivationKV, f feature.Feature) (DecisionRecord, bool, error) {
	mine := DecisionRecord{Feature: f, State: DecisionActivated, ReplicaID: g.self.ReplicaID}
	stored, err := kv.PutIfAbsent(ctx, decisionKey(f), encodeDecision(mine))
	if err != nil {
		return DecisionRecord{}, false, &StoreError{Op: "decide feature " + string(f), Err: err}
	}
	if stored {
		return mine, true, nil
	}
	for {
		rec, raw, err := readDecisionValue(ctx, kv, f)
		if err != nil || rec.State != DecisionOpen {
			return rec, false, err
		}
		mine.Epoch = rec.Epoch
		swapped, err := kv.CompareAndSwap(ctx, decisionKey(f), raw, encodeDecision(mine))
		if err != nil {
			return DecisionRecord{}, false, &StoreError{Op: "decide feature " + string(f), Err: err}
		}
		if swapped {
			return mine, true, nil
		}
	}
}

// encodeDecision encodes rec. A DecisionRecord holds only strings and
// integers, which always encode.
func encodeDecision(rec DecisionRecord) []byte {
	value, _ := json.Marshal(rec)
	return value
}

// readDecision reads the decision record of f, which exists.
func readDecision(ctx context.Context, kv ActivationKV, f feature.Feature) (DecisionRecord, bool, error) {
	rec, _, err := readDecisionValue(ctx, kv, f)
	return rec, false, err
}

// readDecisionValue reads the decision record of f, which exists, and the
// stored bytes a compare-and-swap of it expects.
func readDecisionValue(ctx context.Context, kv ActivationKV, f feature.Feature) (DecisionRecord, []byte, error) {
	value, err := kv.Get(ctx, decisionKey(f))
	if err != nil {
		return DecisionRecord{}, nil, &StoreError{Op: "read decision of feature " + string(f), Err: err}
	}
	rec, err := decodeDecision(f, value)
	return rec, value, err
}

// Withdraw withdraws f's activation on behalf of this member, so that the
// cluster can roll back to a release without f: with no decision it
// creates a withdrawn record naming this member; a withdrawn record gains
// this member (a member already named writes nothing); an open record turns
// withdrawn at its Epoch. Each rewrite is a compare-and-swap, retried when
// another writer wins, so a withdrawal racing the activation resolves by
// the decision key: exactly one stands. An activated decision refuses with
// *WithdrawActivatedError, and a feature this binary does not gate with
// *UnknownFeatureError. Once the withdrawal stands, this member drops its
// prepared ledger entry and its RecordedPrefix key; every other member's
// gate does the same when it reads the record.
func (g *Gate) Withdraw(ctx context.Context, f feature.Feature) error {
	if !slices.Contains(g.features, f) {
		return &UnknownFeatureError{Feature: f}
	}
	stores := g.stores.Load()
	if stores == nil {
		return &StoreError{Op: "withdraw feature " + string(f), Err: errNoAdmissionStore}
	}
	kv := stores.kv
	self := g.self.ReplicaID
	mine := DecisionRecord{Feature: f, State: DecisionWithdrawn, ReplicaID: self, WithdrawnBy: []uint64{self}}
	stored, err := kv.PutIfAbsent(ctx, decisionKey(f), encodeDecision(mine))
	if err != nil {
		return &StoreError{Op: "withdraw feature " + string(f), Err: err}
	}
	for !stored {
		rec, raw, err := readDecisionValue(ctx, kv, f)
		if err != nil {
			return err
		}
		next := rec
		switch {
		case rec.State == DecisionActivated:
			return &WithdrawActivatedError{Feature: f}
		case rec.State == DecisionOpen:
			next = DecisionRecord{Feature: f, State: DecisionWithdrawn, ReplicaID: self, WithdrawnBy: []uint64{self}, Epoch: rec.Epoch}
		case slices.Contains(rec.WithdrawnBy, self):
			stored = true
			continue
		default:
			next.WithdrawnBy = append(slices.Clone(rec.WithdrawnBy), self)
		}
		if stored, err = kv.CompareAndSwap(ctx, decisionKey(f), raw, encodeDecision(next)); err != nil {
			return &StoreError{Op: "withdraw feature " + string(f), Err: err}
		}
	}
	g.logger.Info("feature gate: feature withdrawn by this member", "feature", string(f))
	return g.dropPrepared(ctx, kv, f)
}

// WithdrawDecision withdraws f as Withdraw does and returns the decision
// record that stands after it: withdrawn, naming this member among the
// replicas that withdrew it.
func (g *Gate) WithdrawDecision(ctx context.Context, f feature.Feature) (DecisionRecord, error) {
	if err := g.Withdraw(ctx, f); err != nil {
		return DecisionRecord{}, err
	}
	stores := g.stores.Load()
	if stores == nil {
		return DecisionRecord{}, &StoreError{Op: "read decision of feature " + string(f), Err: errNoAdmissionStore}
	}
	rec, _, err := readDecisionValue(ctx, stores.kv, f)
	return rec, err
}

// dropPrepared undoes this member's prepare of a withdrawn f: it deletes
// its RecordedPrefix key, then removes f from its ledger's prepared list,
// so an older binary starts on the data directory. The key goes first: a
// key never outlives the ledger entry it announces. Each step is skipped
// when already done, so a refresh that reads the same withdrawal writes
// nothing.
func (g *Gate) dropPrepared(ctx context.Context, kv ActivationKV, f feature.Feature) error {
	keys, err := kv.ListAll(ctx, RecordedPrefix+string(f)+"/")
	if err != nil {
		return &StoreError{Op: "list prepared feature " + string(f), Err: err}
	}
	if slices.Contains(keys, recordedKey(f, g.self.ReplicaID)) {
		if err := kv.Delete(ctx, recordedKey(f, g.self.ReplicaID)); err != nil {
			return &StoreError{Op: "withdraw prepared feature " + string(f), Err: err}
		}
	}
	if g.ledgerDir == "" {
		return nil
	}
	g.ledgerMu.Lock()
	defer g.ledgerMu.Unlock()
	return ClearPrepared(g.ledgerDir, f)
}

// settleWithdrawals acts on every withdrawn decision record: this member
// drops its prepared entry for the feature (dropPrepared), and, once the
// committed system-shard membership holds none of the members that
// withdrew, the record is turned open at the next Epoch by compare-and-
// swap, so the activation may run again. A lost swap is another member's
// clear, or a new withdrawal; the next pass reads whichever stands. A
// failure is logged and retried on the next refresh.
func (g *Gate) settleWithdrawals(ctx context.Context, kv ActivationKV) {
	keys, err := kv.ListAll(ctx, DecisionPrefix)
	if err != nil {
		g.logger.Debug("feature gate: decisions unreadable; retrying on refresh", "error", err)
		return
	}
	for _, key := range keys {
		f := feature.Feature(strings.TrimPrefix(key, DecisionPrefix))
		rec, raw, err := readDecisionValue(ctx, kv, f)
		if err != nil || rec.State != DecisionWithdrawn {
			continue
		}
		if err := g.dropPrepared(ctx, kv, f); err != nil {
			g.logger.Warn("feature gate: withdrawn feature still prepared; retrying on refresh",
				"feature", string(f), "error", err)
		}
		if !g.withdrawersRemoved(rec) {
			continue
		}
		open := DecisionRecord{Feature: f, State: DecisionOpen, ReplicaID: g.self.ReplicaID, Epoch: rec.Epoch + 1}
		if swapped, err := kv.CompareAndSwap(ctx, key, raw, encodeDecision(open)); err == nil && swapped {
			g.logger.Info("feature gate: every withdrawing member removed; feature open for activation again",
				"feature", string(f), "epoch", open.Epoch)
		}
	}
}

// withdrawersRemoved reports whether the committed system-shard
// membership, readable and not empty, holds none of rec's withdrawing
// members.
func (g *Gate) withdrawersRemoved(rec DecisionRecord) bool {
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		return false
	}
	members := committedMembers(system)
	if len(members) == 0 {
		return false
	}
	withdrawers := rec.WithdrawnBy
	if len(withdrawers) == 0 {
		withdrawers = []uint64{rec.ReplicaID} // a record naming only its writer
	}
	for _, m := range members {
		if slices.Contains(withdrawers, m.id) {
			return false
		}
	}
	return true
}

// decidedFeature reports whether f has a decision record, by a
// linearizable listing.
func decidedFeature(ctx context.Context, kv ActivationKV, f feature.Feature) (bool, error) {
	keys, err := kv.ListAll(ctx, decisionKey(f))
	if err != nil {
		return false, &StoreError{Op: "list decision of feature " + string(f), Err: err}
	}
	return slices.Contains(keys, decisionKey(f)), nil
}

// EnforceRelease refuses -- with *release.GapError, kept for Refusal --
// when this node is a committed member restarting on a release not
// adjacent to a member's release or the release it last ran
// (checkRestartRelease), and otherwise records this binary's release. Before
// the check it retires the release intents retireIntents allows, so an
// intent this node claimed in an earlier process for a candidate that never
// joined does not refuse an adjacent restart. Start
// runs it after seeding the advertisement view; a node whose state machine
// has no leases, and so cannot advertise or Start, runs it on its own: the
// release history needs no lease, and every node start enforces it. A failed
// record fails the check (a *StoreError): the node does not start on a
// release the history does not hold.
func (g *Gate) EnforceRelease(ctx context.Context, kv ActivationKV) error {
	if kv == nil {
		return &ConfigError{Field: "store"}
	}
	// A joiner that is not yet a member of the system shard has no release
	// to record or check: admission judges it, and the refresh records its
	// release once it is a member.
	self, err := g.AdvertisedSelf()
	if err != nil {
		var notMember *NotAMemberError
		if errors.As(err, &notMember) {
			return nil
		}
		return err
	}
	// The running release is written before it is checked: an admission
	// claims its intent before it lists the records, and this restart
	// records before it lists the intents, so of the two at least one sees
	// the other (see claimRelease). The record written here is provisional
	// ("/pending"): admission reads it as this member's release, but this
	// member's own history does not, and only a passed check makes it
	// accepted (recordRelease). A record already accepted needs no write.
	own := ReleasePrefix + strconv.FormatUint(self.ReplicaID, 10) + "/"
	key := own + release.Version()
	pending := key + releasePendingSuffix
	keys, err := listReleases(ctx, kv)
	if err != nil {
		return err
	}
	// Provisional records of other releases are refused attempts of other
	// binaries on this data directory (only this replica writes them)
	// whose withdrawal failed: remove them, under their own deadline.
	keys = slices.DeleteFunc(keys, func(k string) bool {
		if !strings.HasPrefix(k, own) || !strings.HasSuffix(k, releasePendingSuffix) || k == pending {
			return false
		}
		return g.withdrawRelease(ctx, kv, k) == nil
	})
	provisional := false
	if !slices.Contains(keys, key) {
		provisional = true
		if _, err := kv.PutIfAbsent(ctx, pending, []byte(self.Address)); err != nil {
			return &StoreError{Op: "record release", Err: err}
		}
		if !slices.Contains(keys, pending) {
			keys = append(keys, pending)
		}
	}
	// Intents this node claimed in an earlier process for candidates that
	// never joined (a crash between claim and outcome, or a failed
	// withdraw) would otherwise refuse this restart for good: retire them
	// before the check lists the intents. In a fresh process nothing is
	// kept and the proposal lock is free, so the Own and idle rule applies;
	// another claimant's intents stay.
	g.retireIntents(ctx, kv, self, parseReleases(keys))
	if err := g.checkRestartRelease(ctx, kv); err != nil {
		// The refused release's provisional record is withdrawn whether
		// this call or an earlier attempt of the same binary wrote it, and
		// under its own deadline: the attempt's may be what ended the
		// check. A withdrawal that still fails leaves a provisional record
		// the next start of any binary removes.
		if provisional {
			_ = g.withdrawRelease(ctx, kv, pending)
		}
		var gap *release.GapError
		if errors.As(err, &gap) {
			g.releaseRefusal.Store(gap)
		}
		return err
	}
	// The running release must be on record before the node reports the
	// check passed: an unrecorded release would let the next binary skip
	// the gap check against it. recordRelease writes the accepted record,
	// then removes this member's other records (the provisional one
	// included) and reloads the history. Every record failure refuses the
	// start.
	if err := g.recordRelease(ctx, kv); err != nil {
		var notMember *NotAMemberError
		if errors.As(err, &notMember) {
			return nil
		}
		return err
	}
	return nil
}

// withdrawRelease deletes one of this member's provisional release records
// under a deadline of its own, independent of the caller's: a cleanup must
// not fail because the attempt it cleans up after ran out of time. A
// failure is logged and returned; it is never fatal.
func (g *Gate) withdrawRelease(ctx context.Context, kv ActivationKV, key string) error {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), admitReadTimeout)
	defer cancel()
	if err := kv.Delete(cctx, key); err != nil {
		g.logger.Error("feature gate: provisional release record not withdrawn", "key", key, "error", err)
		return err
	}
	return nil
}

// Start runs the startup check, seeds the advertisement view from every
// store in adverts -- the feature advertisements, and the member
// registrations when dynamic membership keeps them -- and starts the
// background loop that follows advertisement changes and activates
// features. It fails -- and the node must not start -- when the cluster has
// activated a feature this binary lacks, or when this node is a committed
// member restarting on a release not adjacent to another member's
// (checkRestartRelease).
func (g *Gate) Start(ctx context.Context, kv ActivationKV, adverts ...cluster.MembershipStore) error {
	if kv == nil || len(adverts) == 0 || slices.Contains(adverts, nil) {
		return &ConfigError{Field: "store"}
	}
	g.runMu.Lock()
	defer g.runMu.Unlock()
	if g.started {
		return &ConfigError{Field: "already started"}
	}
	if err := g.CheckActivated(ctx, kv); err != nil {
		return err
	}
	// Subscribe before seeding: a record written between the two is then
	// in the seed, the watch, or both, never neither.
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	watches := make([]<-chan cluster.MemberEvent, len(adverts))
	for i, store := range adverts {
		ch, err := store.WatchMembers(runCtx)
		if err != nil {
			g.logger.Warn("feature gate: advertisement watch unavailable; relying on refresh", "error", err)
		}
		watches[i] = ch
	}
	for i, store := range adverts {
		if err := g.reseed(ctx, i, store); err != nil {
			cancel()
			return err
		}
	}
	if err := g.EnforceRelease(ctx, kv); err != nil {
		cancel()
		return err
	}
	g.activate(ctx, kv)
	g.stores.Store(&admissionStores{kv: kv, adverts: slices.Clone(adverts)})

	// changed wakes the run loop after a follower folded an event into
	// the view; one pending wake covers any number of events.
	changed := make(chan struct{}, 1)
	g.started = true
	g.cancel = cancel
	for i, store := range adverts {
		g.wg.Add(1)
		go g.follow(runCtx, i, store, watches[i], changed)
	}
	g.wg.Add(1)
	go g.run(runCtx, kv, adverts, changed)
	return nil
}

// StartAdmission starts the gate for release admission alone, on a node
// whose state machine has no leases. It checks its arguments as Start does,
// runs CheckActivated and EnforceRelease, and then keeps kv and adverts so
// admitRelease, CheckConfigBinding and claimRelease read them afresh. It
// starts no watch, no refresh loop and no activation: an unleased record
// cannot show that a node is still running, so no feature is activated from
// one. adverts hold the joiners' unleased records; a committed member is
// judged by its recorded release. Once this member's release is recorded its
// own joiner record is deleted. A second Start or StartAdmission returns a
// ConfigError; Close releases the gate.
func (g *Gate) StartAdmission(ctx context.Context, kv ActivationKV, adverts ...cluster.MembershipStore) error {
	if kv == nil || len(adverts) == 0 || slices.Contains(adverts, nil) {
		return &ConfigError{Field: "store"}
	}
	g.runMu.Lock()
	defer g.runMu.Unlock()
	if g.started {
		return &ConfigError{Field: "already started"}
	}
	if err := g.CheckActivated(ctx, kv); err != nil {
		return err
	}
	g.unleased.Store(true)
	if err := g.EnforceRelease(ctx, kv); err != nil {
		g.unleased.Store(false)
		return err
	}
	g.stores.Store(&admissionStores{kv: kv, adverts: slices.Clone(adverts)})
	g.started = true
	return nil
}

// Close stops the background loop and releases the proposal lock an
// ambiguous bound add still holds (ProposeBound). It is idempotent.
func (g *Gate) Close() error {
	g.runMu.Lock()
	cancel := g.cancel
	g.cancel = nil
	g.runMu.Unlock()
	if cancel != nil {
		cancel()
	}
	g.fenceMu.Lock()
	if !g.fenceClosed {
		g.fenceClosed = true
		close(g.fenceStop)
	}
	g.fenceMu.Unlock()
	g.fenceWG.Wait()
	g.wg.Wait()
	return nil
}

// follow applies one store's advertisement events, re-subscribing on the
// refresh interval when its watch is unavailable or ends.
func (g *Gate) follow(ctx context.Context, source int, store cluster.MembershipStore, ch <-chan cluster.MemberEvent, changed chan<- struct{}) {
	defer g.wg.Done()
	for {
		if ch != nil && !g.forward(ctx, source, ch, changed) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(g.refresh):
		}
		var err error
		if ch, err = store.WatchMembers(ctx); err != nil {
			g.logger.Warn("feature gate: advertisement watch unavailable; relying on refresh", "error", err)
			ch = nil
		}
	}
}

// forward folds each event of ch into the view as it arrives, until ch
// closes (true: re-subscribe) or ctx ends (false), and tells run the view
// changed. It does not wait for run: an activation pass can hold run for
// many seconds -- its reads wait on a leader, across a leader change among
// them -- and a node's withdrawal queued behind it would keep counting in
// the view all that time (go-qrdb#2365). It does not rely on the store
// closing ch when ctx ends.
//
// Followers of several stores and the run loop's refresh (reseed) thus
// fold into the view concurrently. Both take g.mu, so they serialize; and
// reseed installs a listing only when no event of its store was applied
// while it listed (viewGen), so a refresh never puts back an advertisement
// an event has withdrawn.
func (g *Gate) forward(ctx context.Context, source int, ch <-chan cluster.MemberEvent, changed chan<- struct{}) bool {
	for {
		select {
		case <-ctx.Done():
			return false
		case ev, ok := <-ch:
			if !ok {
				return true
			}
			g.apply(source, ev)
			select {
			case changed <- struct{}{}:
			default: // run has a pass pending already
			}
		}
	}
}

// run re-evaluates the gate whenever a follower changed the view and on a
// timer, which also refreshes the view from the stores. Each pass first
// adopts the activations this replica has applied (adoptApplied): the
// linearizable reads after it wait on a leader, and can take many seconds on
// a slow disk or across a leader change, while the local read does not.
// follow folds the advertisement events into the view; run passes over the
// activations once per change it reports.
func (g *Gate) run(ctx context.Context, kv ActivationKV, adverts []cluster.MembershipStore, changed <-chan struct{}) {
	defer g.wg.Done()
	ticker := time.NewTicker(g.refresh)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-changed:
			g.adoptApplied(ctx, kv)
			g.activate(ctx, kv)
		case <-g.pollRound():
			g.adoptApplied(ctx, kv)
			g.activate(ctx, kv)
		case <-ticker.C:
			g.adoptApplied(ctx, kv)
			for i, store := range adverts {
				if err := g.reseed(ctx, i, store); err != nil {
					g.logger.Warn("feature gate: advertisement refresh failed", "error", err)
				}
			}
			if err := g.recordRelease(ctx, kv); err != nil {
				g.logger.Warn("feature gate: release record failed; retrying on refresh", "error", err)
			}
			if err := g.CheckActivated(ctx, kv); err != nil {
				g.logger.Error("feature gate: activation refresh failed", "error", err)
			}
			g.activate(ctx, kv)
		}
	}
}

// apply folds one advertisement event into the view.
func (g *Gate) apply(source int, ev cluster.MemberEvent) {
	g.mu.Lock()
	defer g.mu.Unlock()
	current := *g.view.Load()
	next := make(map[viewKey]cluster.Member, len(current)+1)
	for k, m := range current {
		next[k] = m
	}
	if g.viewGen == nil {
		g.viewGen = make(map[int]uint64)
	}
	g.viewGen[source]++
	key := viewKey{source: source, nodeID: ev.Member.NodeID}
	switch ev.Type {
	case cluster.MemberJoined:
		next[key] = ev.Member
	case cluster.MemberLeft:
		if _, ok := next[key]; ok {
			g.logger.Info("feature gate: node withdrew its advertisement", "node_id", ev.Member.NodeID)
		}
		delete(next, key)
	}
	g.replaceLocked(next)
}

// reseed replaces one store's part of the view with its current records. A
// list an event of this store overtook -- one apply folded in while the list
// was read --
// may predate that event, so it is dropped rather than undo the event; the
// next refresh lists again.
func (g *Gate) reseed(ctx context.Context, source int, store cluster.MembershipStore) error {
	g.mu.Lock()
	gen := g.viewGen[source]
	g.mu.Unlock()
	members, err := store.ListMembers(ctx)
	if err != nil {
		return &StoreError{Op: "list advertisements", Err: err}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.viewGen[source] != gen {
		// An event of this store was applied while it listed: the listing
		// may predate it, so the view keeps the event and the next refresh
		// lists again.
		g.logger.Debug("feature gate: advertisement refresh raced an event; kept the event", "source", source)
		return nil
	}
	current := *g.view.Load()
	next := make(map[viewKey]cluster.Member, len(current)+len(members))
	for k, m := range current {
		if k.source != source {
			next[k] = m
		}
	}
	for _, m := range members {
		next[viewKey{source: source, nodeID: m.NodeID}] = m
	}
	g.replaceLocked(next)
	return nil
}

// replaceLocked installs next when it differs from the current view. The
// caller holds g.mu.
func (g *Gate) replaceLocked(next map[viewKey]cluster.Member) {
	if sameView(*g.view.Load(), next) {
		return
	}
	g.view.Store(&next)
}

// sameView reports whether two views advertise the same thing.
func sameView(a, b map[viewKey]cluster.Member) bool {
	if len(a) != len(b) {
		return false
	}
	for k, am := range a {
		bm, ok := b[k]
		if !ok || am.Address != bm.Address || am.ReleaseVersion != bm.ReleaseVersion || !slices.Equal(am.Features, bm.Features) {
			return false
		}
	}
	return true
}

// activate prepares, decides and commits every supported feature that
// every system-shard member -- witnesses included -- now supports. The
// decision record (DecisionPrefix) is the commit point and an activated one
// is permanent; withdrawn decisions are settled first (settleWithdrawals),
// and a withdrawn feature stays off and unprepared. While an activated
// decision's committed-acknowledgement round is incomplete the feature is
// not enabled, so each pass runs commit again until every member has
// acknowledged; while one is, the pass records it in roundPending, and the
// run loop runs the next pass after roundPoll rather than the refresh. A
// failure is retried on the next refresh.
func (g *Gate) activate(ctx context.Context, kv ActivationKV) {
	g.settleWithdrawals(ctx, kv)
	waiting := false
	defer func() { g.roundPending.Store(waiting) }()
	for _, f := range g.features {
		if g.activated[f].Load() || !g.decide(g.systemShard, f, true) {
			continue
		}
		rec, _, err := g.prepareAndDecide(ctx, kv, f)
		if err != nil {
			g.logger.Warn("feature gate: activation not decided; retrying on refresh",
				"feature", string(f), "error", err)
			continue
		}
		if rec == nil {
			continue // not every member has prepared yet
		}
		if rec.State != DecisionActivated {
			g.logger.Debug("feature gate: feature decided withdrawn; this node stays off",
				"feature", string(f))
			continue
		}
		if g.commit(ctx, kv, f, rec) {
			waiting = true
		}
	}
}

// prepareAndDecide returns the decision that stands for f, or nil while
// the cluster may not decide it yet. With no decision recorded, this node
// first prepares: its ledger records f as prepared (synced) and it
// announces so under RecordedPrefix; once every committed system-shard
// member has announced (and every candidate was told), it proposes the
// activated decision by create-if-absent. won reports that this node's
// write is the decision.
//
// Prepare before decide: a member that crashes after the decision, before
// its gate observes it, holds f as prepared, and reaches committed from
// the decision when it restarts on a binary that has f. Until the
// decision commits nothing refuses N, so rollback from N+1 to N stays
// possible (rolling-upgrades clause (4)).
func (g *Gate) prepareAndDecide(ctx context.Context, kv ActivationKV, f feature.Feature) (*DecisionRecord, bool, error) {
	decided, err := decidedFeature(ctx, kv, f)
	if err != nil {
		return nil, false, err
	}
	if decided {
		rec, _, err := readDecision(ctx, kv, f)
		if err != nil {
			return nil, false, err
		}
		if rec.State != DecisionOpen {
			return &rec, false, nil
		}
	}
	if err := g.recordPrepared(f); err != nil {
		g.logger.Error("feature gate: feature not prepared in the ledger; "+
			"the cluster cannot activate it until this node prepares it",
			"feature", string(f), "error", err)
		return nil, false, nil
	}
	if _, err := kv.PutIfAbsent(ctx, recordedKey(f, g.self.ReplicaID), nil); err != nil {
		return nil, false, &StoreError{Op: "announce prepared feature " + string(f), Err: err}
	}
	if !g.allRecorded(ctx, kv, f) {
		return nil, false, nil
	}
	rec, won, err := g.decideActivated(ctx, kv, f)
	if err != nil {
		return nil, false, err
	}
	return &rec, won, nil
}

// commit moves f to committed on this node once its decision reads
// activated, and enables it once every member has: the ledger first
// (synced), then this member's acknowledgement under CommittedPrefix,
// then -- only once every committed system-shard member, replica or
// witness, has acknowledged (allCommitted) -- the activation key every
// gate adopts from, then the feature is enabled here. The activation key
// is written by create-if-absent, so whichever member completes the round
// writes it, as does a node that commits after another crashed between
// its acknowledgement and its activation key. Until the round completes
// Enabled and Activated stay false, no entry that needs f is proposed,
// and activate runs commit again on each refresh, and sooner (roundPoll)
// while it reports the round waiting: it returns true then, so a peer's
// acknowledgement, which wakes no follower, is read within roundPoll.
//
// A member that never acknowledges -- one permanently gone, or restarted
// on a binary without f and refused by CheckActivated -- holds f off on
// every member, and the activated decision refuses Withdraw. The way out
// is to remove that member from the system shard: allCommitted counts only
// committed members, so the round then completes. noteWaiting logs the
// members the round waits on at Info whenever that set changes.
func (g *Gate) commit(ctx context.Context, kv ActivationKV, f feature.Feature, rec *DecisionRecord) (waiting bool) {
	if err := g.recordLedger(f); err != nil {
		g.logger.Error("feature gate: decided feature not committed in the ledger; "+
			"this node does not enable it until it commits it",
			"feature", string(f), "error", err)
		return
	}
	if _, err := kv.PutIfAbsent(ctx, committedKey(f, g.self.ReplicaID), nil); err != nil {
		g.logger.Warn("feature gate: committed feature not acknowledged; retrying on refresh",
			"feature", string(f), "error", err)
		return
	}
	missing, ok := g.uncommitted(ctx, kv, f)
	if !ok {
		return true
	}
	g.noteWaiting(f, missing)
	if len(missing) > 0 {
		return true
	}
	value, err := json.Marshal(activationRecord{Feature: f, ReplicaID: rec.ReplicaID})
	if err != nil {
		return
	}
	recorded, err := kv.PutIfAbsent(ctx, ActivationPrefix+string(f), value)
	if err != nil {
		g.logger.Warn("feature gate: activation not recorded; retrying on refresh",
			"feature", string(f), "error", err)
		return
	}
	if !g.activated[f].CompareAndSwap(false, true) {
		return // adopted meanwhile, and logged there
	}
	g.signalChange()
	// The member whose write created the activation record reports the
	// activation, whichever member decided it: under the committed round the
	// decider acknowledges first and the last member to acknowledge records
	// it. Every other member reports observing it.
	if recorded {
		g.logger.Info("feature gate: feature activated cluster-wide", "feature", string(f))
	} else {
		g.logger.Info("feature gate: feature activation observed", "feature", string(f))
	}
	return false
}

// noteWaiting records the members f's committed-acknowledgement round
// waits on and logs them at Info whenever that set changes, so an operator
// sees which member holds an activated feature off (see commit for the way
// out). An empty missing ends the wait, logged once.
func (g *Gate) noteWaiting(f feature.Feature, missing []uint64) {
	ids := make([]string, 0, len(missing))
	for _, id := range missing {
		ids = append(ids, strconv.FormatUint(id, 10))
	}
	now := strings.Join(ids, ",")
	g.waitMu.Lock()
	before, was := g.waitingOn[f]
	if now == "" {
		delete(g.waitingOn, f)
	} else {
		if g.waitingOn == nil {
			g.waitingOn = make(map[feature.Feature]string)
		}
		g.waitingOn[f] = now
	}
	g.waitMu.Unlock()
	switch {
	case now != "" && now != before:
		g.logger.Info("feature gate: activated feature stays off until these system-shard members commit it; "+
			"remove a member that will not return from the system shard",
			"feature", string(f), "waiting_on", now)
	case now == "" && was:
		g.logger.Info("feature gate: every system-shard member committed the feature", "feature", string(f))
	}
}

// roundPoll is how soon the run loop runs another activation pass while a
// committed-acknowledgement round waits: a peer's acknowledgement wakes no
// follower, so without it the round would complete only on the refresh.
func (g *Gate) roundPoll() time.Duration {
	return min(max(g.refresh/5, 50*time.Millisecond), time.Second)
}

// pollRound returns a channel that fires after roundPoll while an
// activation round waits on acknowledgements, and nil -- which never fires --
// otherwise.
func (g *Gate) pollRound() <-chan time.Time {
	if !g.roundPending.Load() {
		return nil
	}
	return time.After(g.roundPoll())
}

// allRecorded reports whether every committed system-shard member, replica
// or witness, has announced under RecordedPrefix that its ledger records f.
// A membership or store read that fails reports false: the activation waits.
func (g *Gate) allRecorded(ctx context.Context, kv ActivationKV, f feature.Feature) bool {
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		return false
	}
	members := committedMembers(system)
	if len(members) == 0 {
		return false
	}
	keys, err := kv.ListAll(ctx, RecordedPrefix+string(f)+"/")
	if err != nil {
		g.logger.Debug("feature gate: ledger records unreadable; retrying on refresh",
			"feature", string(f), "error", err)
		return false
	}
	for _, m := range members {
		if !slices.Contains(keys, recordedKey(f, m.id)) {
			return false
		}
	}
	return g.candidatesTold(ctx, kv, f, members, keys)
}

// allCommitted reports whether every committed system-shard member,
// replica or witness, has acknowledged under CommittedPrefix that its
// ledger holds f as committed. A membership or store read that fails
// reports false: the feature stays disabled until a later pass.
func (g *Gate) allCommitted(ctx context.Context, kv ActivationKV, f feature.Feature) bool {
	missing, ok := g.uncommitted(ctx, kv, f)
	return ok && len(missing) == 0
}

// uncommitted returns the committed system-shard members, replicas then
// witnesses, that have not acknowledged f under CommittedPrefix. ok is false
// when the membership or the acknowledgements are unreadable, or the system
// shard has no committed member: the round is then not complete either.
func (g *Gate) uncommitted(ctx context.Context, kv ActivationKV, f feature.Feature) (missing []uint64, ok bool) {
	system, err := g.members.GroupMembership(g.systemShard)
	if err != nil {
		g.logger.Debug("feature gate: system-shard membership unreadable; the round waits and retries",
			"feature", string(f), "error", err)
		return nil, false
	}
	members := committedMembers(system)
	if len(members) == 0 {
		g.logger.Debug("feature gate: system-shard membership lists no committed member; the round waits and retries",
			"feature", string(f))
		return nil, false
	}
	keys, err := kv.ListAll(ctx, CommittedPrefix+string(f)+"/")
	if err != nil {
		g.logger.Debug("feature gate: commit acknowledgements unreadable; retrying on refresh",
			"feature", string(f), "error", err)
		return nil, false
	}
	for _, m := range members {
		if !slices.Contains(keys, committedKey(f, m.id)) {
			missing = append(missing, m.id)
		}
	}
	return missing, true
}

// candidatesTold reports whether every enrolled candidate -- a node with a
// feature advertisement that is not a committed system-shard member yet --
// was told of f at enrolment or has recorded it since. The enrolling member
// advertises a joiner and then tells it the activations it reads
// (RecordTold); member add refuses a candidate enrolled before an
// activation (checkTold). Holding f's activation until such a candidate is
// admitted, when its own gate records f as a member, or until its
// advertisement lapses, keeps an enrolment that raced the activation valid.
func (g *Gate) candidatesTold(ctx context.Context, kv ActivationKV, f feature.Feature, members []committedMember, recorded []string) bool {
	view, err := g.admissionView(ctx)
	if err != nil {
		g.logger.Debug("feature gate: advertisements unreadable; retrying on refresh",
			"feature", string(f), "error", err)
		return false
	}
	var told []string
	toldRead := false
	for k, rec := range view {
		if slices.ContainsFunc(members, func(m committedMember) bool { return m.id == k.nodeID }) {
			continue
		}
		if slices.Contains(recorded, recordedKey(f, k.nodeID)) {
			continue
		}
		if !toldRead {
			if told, err = kv.ListAll(ctx, ToldPrefix+string(f)+"/"); err != nil {
				g.logger.Debug("feature gate: told records unreadable; retrying on refresh",
					"feature", string(f), "error", err)
				return false
			}
			toldRead = true
		}
		if slices.Contains(told, toldKey(f, k.nodeID)) {
			continue
		}
		g.logger.Debug("feature gate: activation waits for an enrolled candidate",
			"feature", string(f), "replica_id", k.nodeID, "address", rec.Address)
		return false
	}
	return true
}
