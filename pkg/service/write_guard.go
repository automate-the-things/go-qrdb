// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"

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
// implements FeatureGatedHost, and until its feature gate enables
// featuregate.GuardedWrites for the group the command is proposed unguarded:
// the database's drop fence is then the check made when the database is
// resolved, before the write, as it was before guarded writes existed. A
// Host that does not implement it -- standalone, transportless, or a test
// double -- has every replica running this binary.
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
var sqlDataSupported = slices.Contains(featuregate.Supported(), featuregate.SQLData)

// collectionSequencePrefix starts the name of every collection-owned sequence.
const collectionSequencePrefix = "__collection:"

// databaseCollationKey holds a SQL database's default collation; pkg/sql/provider
// writes it.
const databaseCollationKey = "__sys:db/collation"

// sqlDataPrefixes are the key spaces that hold SQL schemas and rows: table
// and view definitions, rows, index entries, generation counters.
var sqlDataPrefixes = []string{
	tableCatalogPrefix, viewCatalogPrefix, tableDataPrefix, tableIndexPrefix, tableGenerationPrefix,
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
		return !strings.Contains(seq, ":"+collectionSequencePrefix)
	}
	return key == databaseCollationKey || slices.ContainsFunc(sqlDataPrefixes, func(p string) bool {
		return strings.HasPrefix(key, p)
	})
}

// sqlKeyWriteAllowed is dataFeatureRequired for a write of key: it asks for
// featuregate.SQLData when key holds SQL data, and admits any other key. SQL
// has no command of its own -- its schemas and rows are ordinary keys the KV,
// MVCC and transaction services write -- so those services ask, and no SQL
// writer above them can miss the check.
func sqlKeyWriteAllowed(host any, shardID uint64, key string) error {
	if !sqlDataSupported || !isSQLDataKey(key) {
		return nil
	}
	return dataFeatureRequired(host, shardID, featuregate.SQLData)
}

// sqlOpsWriteAllowed is sqlKeyWriteAllowed for the writes of a transaction's
// branches, nested transactions included. Compares and reads ask nothing.
func sqlOpsWriteAllowed(host any, shardID uint64, branches ...[]Op) error {
	if !sqlDataSupported || !slices.ContainsFunc(branches, writesSQLData) {
		return nil
	}
	return dataFeatureRequired(host, shardID, featuregate.SQLData)
}

func writesSQLData(ops []Op) bool {
	return slices.ContainsFunc(ops, func(op Op) bool {
		switch op.Type {
		case OpGet, OpRange:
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
// the same order.
func (g WriteGuard) Equal(other WriteGuard) bool {
	if len(g.compares) != len(other.compares) {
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
// compare the two share.
func (g WriteGuard) merge(other WriteGuard) WriteGuard {
	merged := g.compares
	for _, c := range other.compares {
		if !containsFrame(merged, c) {
			merged = append(merged[:len(merged):len(merged)], c)
		}
	}
	return WriteGuard{compares: merged}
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
	if len(merged.compares) == len(existing.compares) {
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

// guardCommand wraps cmd with ctx's guard for proposal to shardID on host.
// It returns cmd unchanged when ctx carries no guard, or when host's feature
// gate has not enabled guarded writes for the group: a replica that cannot
// apply OpGuarded would refuse it while its peers apply it.
func guardCommand(ctx context.Context, host Host, shardID uint64, cmd []byte) ([]byte, error) {
	g := WriteGuardFrom(ctx)
	if g.IsZero() {
		return cmd, nil
	}
	if gated, ok := host.(FeatureGatedHost); ok && !gated.FeatureEnabled(shardID, featuregate.GuardedWrites) {
		return cmd, nil
	}
	return g.wrap(cmd)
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

// proposeWithMode is propose for a write with an explicit durability mode.
func proposeWithMode(ctx context.Context, host Host, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	guarded, err := guardCommand(ctx, host, shardID, cmd)
	if err != nil {
		return sm.Result{}, err
	}
	return host.ProposeWithMode(ctx, shardID, guarded, mode)
}
