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

package service

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// Write guards
//
// A WriteGuard is a set of compares that must hold, at the log position of
// the entry being applied, for a write to apply at all. It rides on the
// request context rather than on every servicer method for the same reason
// the tenant does (tenant.WithTenantID): it is a property of WHICH database the
// request is scoped to, established once where that scope is resolved
// (pkg/server's namespaced views), and every write the request makes through
// any servicer in this package must carry it.
//
// That "any" is the property this design exists for. Every Raft proposal in
// this package goes through propose or proposeWithMode below, and both wrap
// the command with the context's guard (protocol.OpGuarded). A verb cannot
// forget the guard, because no verb proposes any other way -- which is
// exactly how the check-then-write fence this replaced kept failing: one
// method per wrapper at a time (go-qrdb#482).
//
// A context with no guard proposes the command unchanged, so every existing
// caller, and every command already in a Raft log, behaves exactly as
// before.
//
// A guarded command is only ever sent to a group every replica of which can
// apply it. A Host whose groups can hold replicas running different binaries
// implements FeatureGatedHost. Until its feature gate enables
// featuregate.GuardedWrites for the group, a write whose guard cannot be
// enforced is refused with *featuregate.NotActivatedError and nothing is
// proposed. The one exception is a guard that is only a drop fence
// (DropFenceGuard): its command is proposed unguarded, and the check made
// when the database is resolved, before the write, is then the only one. A
// Host that does not implement FeatureGatedHost -- standalone,
// transportless, or a test double -- has every replica running this binary.
//
// The same rule holds wherever a guard cannot be evaluated: a write in
// writemode.WALDurable returns before the state machine has answered, and a
// BackendKVService has no command to carry a guard. Both refuse a guard that
// is not only a drop fence with *CapabilityUnsupportedError.
// ---------------------------------------------------------------------------

// FeatureGatedHost is implemented by a Host whose Raft groups can hold
// replicas running binaries other than this one. FeatureEnabled reports
// whether every replica of shardID's group can apply commands that use
// feature (see pkg/cluster/featuregate).
type FeatureGatedHost interface {
	FeatureEnabled(shardID uint64, feature feature.Feature) bool
}

// dataFeatureRecorder is implemented by a Host that records a data feature
// (featuregate.IsDataFeature) when its data is first written: a standalone
// node's backend.LocalBackend and the raft HostAdapter. RecordDataFeature
// returns nil once a write of f may reach storage, and otherwise the error
// that refuses it.
type dataFeatureRecorder interface {
	RecordDataFeature(shardID uint64, f feature.Feature) error
}

// dataFeatureRequired is the check a service makes before a write of the data
// feature f's data to shardID's group (SPEC row feature-data-manifest): a
// node without a feature gate commits f to its data directory's activation
// ledger, durably, before the write; a gated node refuses with
// *feature.NotActiveError until its cluster has activated f. A host that
// neither records nor gates -- a test double -- admits the write.
func dataFeatureRequired(host any, shardID uint64, f feature.Feature) error {
	if r, ok := host.(dataFeatureRecorder); ok {
		return r.RecordDataFeature(shardID, f)
	}
	if gated, ok := host.(FeatureGatedHost); ok && !gated.FeatureEnabled(shardID, f) {
		return &feature.NotActiveError{Feature: f, ShardID: shardID}
	}
	return nil
}

// sqlDataSupported reports whether this build has SQL (qrdb_sql). A build
// without it has no SQL writer and no SQLData feature to record or wait for,
// so a write of a key that only looks like SQL data is an ordinary one there.
// featuregate.Supported is fixed when the program is built, so one read of it
// at start holds for the life of the process.
var sqlDataSupported = slices.Contains(featuregate.Supported(), featuregate.SQLData)

// collectionSequencePrefix starts the name of every collection-owned sequence.
const collectionSequencePrefix = "__collection:"

// databaseCollationKey holds a SQL database's default collation; pkg/sql/provider
// writes it.
const databaseCollationKey = "__sys:db/collation"

// sqlDataPrefixes are the key spaces that hold SQL schemas, rows and grants:
// table and view definitions, rows, index entries, generation counters, the
// privilege catalog.
var sqlDataPrefixes = []string{
	tableCatalogPrefix, viewCatalogPrefix, tableDataPrefix, tableIndexPrefix, tableGenerationPrefix, privilegeCatalogPrefix,
}

// isSQLDataKey reports whether key holds SQL data, directly or inside a
// "<tenant>/<database>/" namespace. A sequence counter does unless it is a
// collection's, the one other owner of sequences.
func isSQLDataKey(key string) bool {
	if isUnscopedSQLDataKey(key) {
		return true
	}
	ns, ok := tenantid.NamespaceOf([]byte(key))
	return ok && isUnscopedSQLDataKey(key[len(ns):])
}

func isUnscopedSQLDataKey(key string) bool {
	if !strings.HasPrefix(key, "__") {
		return false
	}
	if seq, ok := strings.CutPrefix(key, tableSequencePrefix); ok {
		return !isCollectionSequence(seq)
	}
	return key == databaseCollationKey || slices.ContainsFunc(sqlDataPrefixes, func(p string) bool {
		return strings.HasPrefix(key, p)
	})
}

// isCollectionSequence reports whether seq, a sequence key without
// tableSequencePrefix, is a collection's: "<database>:__collection:<name>".
// No part escapes a ':', so one key can also read as a SQL sequence's, and
// then counts as that.
func isCollectionSequence(seq string) bool {
	return strings.Contains(seq, ":"+collectionSequencePrefix) && !canBeSQLSequence(seq)
}

// canBeSQLSequence reports whether some split of seq at a ':' into database
// and name gives a name SQL writes: tableIDSequenceName, UserSequenceName,
// TableAutoIncrementSequenceName or TableRowIDSequenceName. The last two end
// in a table ID, which is digits only.
func canBeSQLSequence(seq string) bool {
	if strings.Contains(seq, ":"+userSequencePrefix) || strings.HasSuffix(seq, ":"+tableIDSequenceName) {
		return true
	}
	rest := strings.TrimRight(seq, "0123456789")
	return rest != seq &&
		(strings.HasSuffix(rest, ":"+autoIncrementSequencePrefix) || strings.HasSuffix(rest, ":"+rowIDSequencePrefix))
}

// sqlKeyWriteAllowed is dataFeatureRequired for a write of key: it asks for
// featuregate.SQLData when key holds SQL data, and admits any other key. SQL
// has no command of its own -- its schemas and rows are ordinary keys the KV,
// MVCC, transaction and batch services write -- so every method of theirs that
// stores a value under a caller's key asks, and no SQL writer above them can
// miss the check. A delete stores no value and asks nothing, in any form.
//
// The check precedes the proposal, so a refusal is marked ErrNotStored.
func sqlKeyWriteAllowed(host any, shardID uint64, key string) error {
	if !sqlDataSupported || !isSQLDataKey(key) {
		return nil
	}
	return markNotStored(dataFeatureRequired(host, shardID, featuregate.SQLData))
}

// sqlMoveWriteAllowed is sqlKeyWriteAllowed for the keys a prefix move stores.
// Which keys those are is known only when the move applies, so it asks
// whenever one of them can hold SQL data.
func sqlMoveWriteAllowed(host any, shardID uint64, dst string) error {
	if !sqlDataSupported || !canHoldSQLData(dst) {
		return nil
	}
	return markNotStored(dataFeatureRequired(host, shardID, featuregate.SQLData))
}

// canHoldSQLData reports whether some key that starts with prefix holds SQL
// data. A moved key is the destination prefix and the rest of its source key,
// and that rest is any bytes, so it can complete a "<tenant>/<database>/"
// namespace, the start of a SQL key, or both. A source prefix narrows nothing:
// it is the part a move takes off.
func canHoldSQLData(prefix string) bool {
	if canHoldUnscopedSQLData(prefix) {
		return true
	}
	if ns, ok := tenantid.NamespaceOf([]byte(prefix)); ok {
		return canHoldUnscopedSQLData(prefix[len(ns):])
	}
	// The rest can complete a namespace unless a segment is already empty.
	tenant, database, split := strings.Cut(prefix, "/")
	return !split || (tenant != "" && !strings.HasPrefix(database, "/"))
}

func canHoldUnscopedSQLData(prefix string) bool {
	if strings.HasPrefix(databaseCollationKey, prefix) || overlaps(tableSequencePrefix, prefix) {
		return true
	}
	return slices.ContainsFunc(sqlDataPrefixes, func(p string) bool { return overlaps(p, prefix) })
}

// overlaps reports whether some key starts with both a and b.
func overlaps(a, b string) bool {
	return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
}

// sqlOpsWriteAllowed is sqlKeyWriteAllowed for the puts of a batch or of a
// transaction's branches, nested transactions included. Compares, reads and
// deletes ask nothing.
func sqlOpsWriteAllowed(host any, shardID uint64, branches ...[]Op) error {
	if !sqlDataSupported || !slices.ContainsFunc(branches, writesSQLData) {
		return nil
	}
	return markNotStored(dataFeatureRequired(host, shardID, featuregate.SQLData))
}

// sqlDataRecord is a service's part in recording SQL data for a write that
// stores some only when its condition holds.
//
// A cluster's activation does not depend on one write, so there the service
// asks first. A standalone node records SQL data by writing it into its
// ledger, for good, so there the service first lets the state machine decide
// the condition with a command that stores no SQL key. If the condition does
// not hold, that command's answer is the answer of the write. If it does, the
// node records SQL data and the service proposes the write itself. SQL data is
// therefore never applied unrecorded, whatever is written in between.
type sqlDataRecord struct {
	// admitted is set once the host admitted SQL data, which it does for good:
	// from then on no write has to find out first.
	admitted atomic.Bool
}

// decidesFirst reports whether the condition of a write to host is to be
// decided before the host is asked to record SQL data.
func (r *sqlDataRecord) decidesFirst(host Host) bool {
	if r.admitted.Load() || host.NodeIdentity() != "" {
		return false
	}
	_, records := host.(dataFeatureRecorder)
	return records
}

// admit is dataFeatureRequired for SQL data. The write is not proposed yet, so
// a refusal is marked ErrNotStored.
func (r *sqlDataRecord) admit(host Host, shardID uint64) error {
	if err := dataFeatureRequired(host, shardID, featuregate.SQLData); err != nil {
		return markNotStored(err)
	}
	r.admitted.Store(true)
	return nil
}

// admitSwap is sqlKeyWriteAllowed for a compare-and-swap of key from expected.
// It reports whether the swap is to be proposed: false is its answer, decided
// by a swap of expected for itself. get reads the stored value; when that
// matches, the swap of expected for itself is left out, as it would only add a
// revision.
func (r *sqlDataRecord) admitSwap(ctx context.Context, host Host, shardID uint64, key string, expected []byte, get func(context.Context, string) ([]byte, error)) (bool, error) {
	if !sqlDataSupported || !isSQLDataKey(key) {
		return true, nil
	}
	if r.decidesFirst(host) {
		if stored, err := get(ctx, key); err != nil || !bytes.Equal(stored, expected) {
			same, err := protocol.EncodeCompareAndSwap([]byte(key), expected, expected)
			if err != nil {
				return false, &EncodeRequestError{Err: err}
			}
			if swapped, err := proposeSwap(ctx, host, shardID, same); err != nil || !swapped {
				return false, err
			}
		}
	}
	return true, r.admit(host, shardID)
}

// proposeSwap proposes cmd, an encoded compare-and-swap, and reports whether
// the state machine made the swap.
func proposeSwap(ctx context.Context, host Host, shardID uint64, cmd []byte) (bool, error) {
	result, err := propose(ctx, host, shardID, cmd)
	if err != nil {
		return false, translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return false, resultErr
	}
	return result.Value == protocol.ResultSwapped, nil
}

// admitBranches asks for SQL data before a transaction is proposed whose
// success and failure branches store some as the two flags say; conditional is
// false for a transaction without compares, which never runs its failure
// branch. When the branches differ and the compares are to be decided first,
// it runs decide, which proposes the transaction without the operations of the
// branch that stores SQL data and reports whether the compares held. It
// reports whether the transaction itself is still to be proposed: if not,
// decide ran the branch the compares chose, and its answer is the answer.
func (r *sqlDataRecord) admitBranches(host Host, shardID uint64, conditional, success, failure bool, decide func() (succeeded bool, err error)) (bool, error) {
	failure = failure && conditional
	if !sqlDataSupported || (!success && !failure) {
		return true, nil
	}
	if success != failure && conditional && decide != nil && r.decidesFirst(host) {
		if succeeded, err := decide(); err != nil || succeeded != success {
			return false, err
		}
	}
	return true, r.admit(host, shardID)
}

// sqlEntityOpsWriteAllowed is sqlOpsWriteAllowed for entity operations, which
// store a value under EntityKey of their type and ID. Every type but a read
// and a delete counts as one that stores a value.
func sqlEntityOpsWriteAllowed[O BatchEntityOp | TransactionEntityOp](host any, shardID uint64, branches ...[]O) error {
	if !sqlDataSupported || !slices.ContainsFunc(branches, entityOpsWriteSQLData[O]) {
		return nil
	}
	return markNotStored(dataFeatureRequired(host, shardID, featuregate.SQLData))
}

func entityOpsWriteSQLData[O BatchEntityOp | TransactionEntityOp](ops []O) bool {
	return slices.ContainsFunc(ops, func(o O) bool {
		op := TransactionEntityOp(o)
		switch entityOpTypeHandlers[op.Type] {
		case protocol.OpMVCCRange, protocol.OpMVCCDelete:
			return false
		}
		return isSQLDataKey(EntityKey(op.EntityType, op.ID))
	})
}

func writesSQLData(ops []Op) bool {
	return slices.ContainsFunc(ops, func(op Op) bool {
		switch op.Type {
		case OpGet, OpRange, OpDelete:
			return false
		case OpTxn:
			return op.Txn != nil && (writesSQLData(op.Txn.Success) || writesSQLData(op.Txn.Failure))
		default:
			return isSQLDataKey(string(op.Key))
		}
	})
}

// ReplicaAdmitter is implemented by a Host (or RaftHost) whose groups gate
// features. AdmitReplica refuses -- with *featuregate.UnsupportedReplicaError
// -- to add a replica of shardID on the node at raftAddr when that node does
// not advertise every feature the group uses: go-quicraft replays the log to
// a new member, and it would diverge on the first entry it cannot apply.
// Every path that adds a replica asks before it changes anything.
type ReplicaAdmitter interface {
	AdmitReplica(shardID uint64, raftAddr string) error
}

// admitReplica asks h, when it gates features, whether a replica of shardID
// may be added on raftAddr.
func admitReplica(h any, shardID uint64, raftAddr string) (featuregate.ConfigBinding, error) {
	if a, ok := h.(configBoundAdmitter); ok {
		return a.AdmitReplicaAt(shardID, raftAddr)
	}
	if a, ok := h.(ReplicaAdmitter); ok {
		return featuregate.ConfigBinding{}, a.AdmitReplica(shardID, raftAddr)
	}
	return featuregate.ConfigBinding{}, nil
}

// proposeBound runs propose, the add bound to b, which returns once the add
// commits or is refused, or with a non-nil pending channel once its wait ends
// with the outcome unknown (closed once the outcome is definitive, or once
// stop closes and propose gives up resolving it). go-quicraft makes the
// change-ID comparison for a non-zero configChangeIndex but skips it for 0,
// and makes no release comparison at all, so every Required binding goes
// through the host's featuregate.Gate.ProposeBound: it compares the change ID
// (for 0 too) and whether a compared member's release changed since admission
// (a restart on another release changes no configuration), and holds the
// gate's per-node lock from that recheck through the add's outcome (past
// propose's return while pending is open), so no other bound add through this
// node commits in between; its stop closes when the gate closes. With no gate
// or a binding that is not Required, nothing is fenced: propose gets an
// already closed stop, so it resolves nothing and returns no pending.
// ctx bounds the wait for the gate's lock, which an ambiguous add's fence
// can hold: a request whose ctx ends first returns ctx.Err() and proposes
// nothing. Unfenced, propose is skipped only when ctx has already ended.
func proposeBound(ctx context.Context, h any, shardID uint64, b featuregate.ConfigBinding, propose func(stop <-chan struct{}) (pending <-chan struct{}, err error)) error {
	if b.Required {
		if a, ok := h.(configBoundAdmitter); ok {
			return a.ProposeBound(ctx, shardID, b, propose)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := propose(featuregate.Unfenced)
	return err
}

// staleConfiguration reports whether err refuses an add because the
// configuration it was bound to changed after admission.
func staleConfiguration(err error) bool {
	var stale *featuregate.StaleConfigurationError
	return errors.Is(err, quicraft.ErrStaleConfigChange) || errors.As(err, &stale)
}

// configBoundAdmitter is a ReplicaAdmitter that also returns the
// system-shard configuration its release check compared against
// (featuregate.Gate.AdmitReplicaAt; not Required for another shard, or when
// no membership was compared), and compares a binding with the current
// configuration (featuregate.Gate.CheckConfigBinding). AddMember passes the
// binding's change ID as the add's configChangeIndex, so go-quicraft refuses
// the add as stale when the membership changed after admission, and
// compares a binding to change ID 0 itself, which go-quicraft cannot.
// ProposeBound runs that comparison and the proposal through its result
// under the gate's per-node lock (featuregate.Gate.ProposeBound), passing
// propose a stop that closes when the gate closes; it waits for that lock
// only until ctx ends.
type configBoundAdmitter interface {
	AdmitReplicaAt(shardID uint64, raftAddr string) (featuregate.ConfigBinding, error)
	CheckConfigBinding(shardID uint64, b featuregate.ConfigBinding) error
	ProposeBound(ctx context.Context, shardID uint64, b featuregate.ConfigBinding, propose func(stop <-chan struct{}) (pending <-chan struct{}, err error)) error
}

// WriteGuard is a precondition carried by every write proposed under a
// context it is attached to. The zero value guards nothing.
//
// It holds its compares already encoded (protocol.EncodeCompare) and
// validated, so attaching and merging guards cannot fail and wrapping a
// proposal is one call to protocol.EncodeGuarded.
type WriteGuard struct {
	compares [][]byte

	// fenceOnly marks a guard made only of drop fences (DropFenceGuard), the
	// one guard a write may be proposed without where it cannot be enforced.
	// Every write to a named database carries one, so refusing it there would
	// stop all writes to named databases during a rolling upgrade, and those
	// of the compaction scheduler and the keyspace reclaimer. Dropping it
	// leaves the check made when the database is resolved, which is what
	// protected these writes before guarded writes existed. Any other guard is
	// a condition its caller relies on, so the zero value is "enforce or
	// refuse".
	fenceOnly bool
}

// NewWriteGuard compiles compares into a WriteGuard. Only CompareVersion and
// CompareValue are accepted: a guard is evaluated on every state machine,
// several of which keep no revisions (see protocol.OpGuarded).
func NewWriteGuard(compares ...Compare) (WriteGuard, error) {
	if len(compares) == 0 {
		return WriteGuard{}, nil
	}
	encoded := make([][]byte, len(compares))
	for i, c := range compares {
		enc, err := protocol.EncodeCompare(c.Key, byte(c.Target), byte(c.Result), c.Value, c.Version, c.CreateRevision, c.ModRevision)
		if err != nil {
			return WriteGuard{}, &WriteGuardError{Err: err}
		}
		encoded[i] = enc
	}
	if err := protocol.ValidateGuard(encoded); err != nil {
		return WriteGuard{}, &WriteGuardError{Err: err}
	}
	return WriteGuard{compares: encoded}, nil
}

// IsZero reports whether g guards nothing.
func (g WriteGuard) IsZero() bool {
	return len(g.compares) == 0
}

// Equal reports whether g and other enforce exactly the same compares, in
// the same order, and are treated alike where they cannot be enforced.
func (g WriteGuard) Equal(other WriteGuard) bool {
	if len(g.compares) != len(other.compares) || g.fenceOnly != other.fenceOnly {
		return false
	}
	for i := range g.compares {
		if !bytes.Equal(g.compares[i], other.compares[i]) {
			return false
		}
	}
	return true
}

// merge returns a guard enforcing both g and other, without repeating a
// compare the two share. It is a drop fence only when both are. A drop fence
// goes before the compares of any other guard, whichever was attached first:
// the state machine reports the first compare that fails, so a write to a
// dropped database is refused as dropped even when its other condition fails
// too.
func (g WriteGuard) merge(other WriteGuard) WriteGuard {
	if g.IsZero() {
		return other
	}
	if other.IsZero() {
		return g
	}
	first, second := g, other
	if other.fenceOnly && !g.fenceOnly {
		first, second = other, g
	}
	merged := first.compares
	for _, c := range second.compares {
		if !containsFrame(merged, c) {
			merged = append(merged[:len(merged):len(merged)], c)
		}
	}
	return WriteGuard{compares: merged, fenceOnly: g.fenceOnly && other.fenceOnly}
}

// wrap returns cmd wrapped with g. cmd must be a complete, non-empty command
// that is not itself guarded; every encoder in this package produces one.
func (g WriteGuard) wrap(cmd []byte) ([]byte, error) {
	guarded, err := protocol.EncodeGuarded(g.compares, cmd)
	if err != nil {
		return nil, &WriteGuardError{Err: err}
	}
	return guarded, nil
}

// writeGuardKey is the context key for the request's WriteGuard.
type writeGuardKey struct{}

// WithWriteGuard returns a context whose writes carry g in addition to any
// guard ctx already carries. Attaching the same compare twice -- a
// collection view over a namespaced KV view, both scoped to one database --
// is idempotent.
func WithWriteGuard(ctx context.Context, g WriteGuard) context.Context {
	if g.IsZero() {
		return ctx
	}
	existing := WriteGuardFrom(ctx)
	merged := existing.merge(g)
	if len(merged.compares) == len(existing.compares) && merged.fenceOnly == existing.fenceOnly {
		return ctx
	}
	return context.WithValue(ctx, writeGuardKey{}, merged)
}

// WriteGuardFrom returns the guard ctx carries, or the zero WriteGuard.
func WriteGuardFrom(ctx context.Context) WriteGuard {
	g, _ := ctx.Value(writeGuardKey{}).(WriteGuard)
	return g
}

// containsFrame reports whether frames already holds an encoded compare
// equal to f.
func containsFrame(frames [][]byte, f []byte) bool {
	for _, x := range frames {
		if bytes.Equal(x, f) {
			return true
		}
	}
	return false
}

// guardCommand wraps cmd with ctx's guard for proposal to shardID on host. It
// returns cmd unchanged when ctx carries no guard. While host's feature gate
// has not enabled guarded writes for the group, a replica that cannot apply
// OpGuarded would refuse it while its peers apply it, so no guard is sent: a
// drop fence is left off the command (see WriteGuard.fenceOnly), and a write
// with any other guard is refused.
func guardCommand(ctx context.Context, host Host, shardID uint64, cmd []byte) ([]byte, error) {
	g := WriteGuardFrom(ctx)
	if g.IsZero() {
		return cmd, nil
	}
	if gated, ok := host.(FeatureGatedHost); ok && !gated.FeatureEnabled(shardID, featuregate.GuardedWrites) {
		if g.fenceOnly {
			return cmd, nil
		}
		return nil, markNotStored(&featuregate.NotActivatedError{
			Missing: []feature.Feature{featuregate.GuardedWrites},
			Cause:   &feature.NotActiveError{Feature: featuregate.GuardedWrites, ShardID: shardID},
		})
	}
	return g.wrap(cmd)
}

// refuseUnenforceableGuard refuses a write that carries a guard other than a
// drop fence on a path that cannot evaluate one; reason says which path.
func refuseUnenforceableGuard(ctx context.Context, reason string) error {
	if g := WriteGuardFrom(ctx); g.IsZero() || g.fenceOnly {
		return nil
	}
	return &CapabilityUnsupportedError{Message: reason}
}

// GuardsEnforced reports whether a write this service proposes carries its
// context's WriteGuard: always, unless the Host gates features and has not
// enabled guarded writes for the group (see guardCommand).
func (s *KVService) GuardsEnforced() bool {
	gated, ok := s.host.(FeatureGatedHost)
	return !ok || gated.FeatureEnabled(s.shardID, featuregate.GuardedWrites)
}

// propose is the single path every synchronous Raft write in this package
// takes: the command is wrapped with the context's WriteGuard, if any, and
// proposed to shardID.
func propose(ctx context.Context, host Host, shardID uint64, cmd []byte) (sm.Result, error) {
	guarded, err := guardCommand(ctx, host, shardID, cmd)
	if err != nil {
		return sm.Result{}, err
	}
	return host.SyncPropose(ctx, shardID, guarded)
}

// proposeWithMode is propose for a write with an explicit durability mode. In
// writemode.WALDurable the caller is answered before the state machine applies
// the entry, so it would never learn that its guard refused the write: a guard
// other than a drop fence is refused there.
func proposeWithMode(ctx context.Context, host Host, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	if mode == writemode.WALDurable {
		if err := refuseUnenforceableGuard(ctx, "a write guard cannot be enforced in WAL-durable write mode"); err != nil {
			return sm.Result{}, err
		}
	}
	guarded, err := guardCommand(ctx, host, shardID, cmd)
	if err != nil {
		return sm.Result{}, err
	}
	return host.ProposeWithMode(ctx, shardID, guarded, mode)
}
