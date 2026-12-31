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

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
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
// proposed. Two guards are left off the command instead, because a check made
// before the write stands on its own until then: a guard that is only a drop
// fence (DropFenceGuard), checked when the database is resolved, and the guard
// a WithGuardedWriteCheck check returns, whose check ran at propose time. A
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

// writeCheckKey is the context key for the request's write checks.
type writeCheckKey struct{}

// WithWriteCheck returns a context whose writes first run check, after any
// check ctx already carries; a check's error refuses the write before it is
// proposed. Unlike a WriteGuard it is decided on the proposing node at
// propose time, not by the state machine at apply time: it is for a policy
// the log cannot compare, such as a tenant's effective isolation policy.
// A nil check returns ctx unchanged.
func WithWriteCheck(ctx context.Context, check func(context.Context) error) context.Context {
	if check == nil {
		return ctx
	}
	existing, _ := ctx.Value(writeCheckKey{}).([]func(context.Context) error)
	checks := append(append([]func(context.Context) error(nil), existing...), check)
	return context.WithValue(ctx, writeCheckKey{}, checks)
}

// CheckWrite runs the write checks ctx carries (WithWriteCheck), in order,
// and returns the first error. Every proposal runs it (guardCommand).
func CheckWrite(ctx context.Context) error {
	checks, _ := ctx.Value(writeCheckKey{}).([]func(context.Context) error)
	for _, check := range checks {
		if err := check(ctx); err != nil {
			return err
		}
	}
	return nil
}

// guardedWriteCheckKey is the context key for the request's guarded write
// checks.
type guardedWriteCheckKey struct{}

// WithGuardedWriteCheck returns a context whose writes run check before they
// are proposed, after any check ctx already carries, and carry the guard it
// returns beside the context's own (WithWriteGuard); its error refuses the
// write. The guard is read at propose time and decided at apply time: check
// reads the values the write depends on, and the guard it returns compares
// them, in the write's own Raft command, on every replica. It is for a
// policy a concurrent change records in the log before it acts, such as a
// tenant's isolation epoch.
//
// Until featuregate.GuardedWrites is on, check still runs and still refuses,
// but the guard it returns is left off the command (guardCommand). So it may
// back only a change that is itself refused until the feature is on, as an
// isolation tightening is: then no such change can race the write, and
// refusing the write would stop every write to a shared store during a
// rolling upgrade. A condition that must hold regardless belongs in
// WithWriteGuard. A nil check returns ctx unchanged.
func WithGuardedWriteCheck(ctx context.Context, check func(context.Context) (WriteGuard, error)) context.Context {
	if check == nil {
		return ctx
	}
	existing, _ := ctx.Value(guardedWriteCheckKey{}).([]func(context.Context) (WriteGuard, error))
	checks := append(append([]func(context.Context) (WriteGuard, error)(nil), existing...), check)
	return context.WithValue(ctx, guardedWriteCheckKey{}, checks)
}

// guardRefusalKey is the context key for the request's guard refusal
// mappers.
type guardRefusalKey struct{}

// WithGuardRefusal returns a context whose writes report a refused guard
// (*WriteGuardRefusedError) as the first non-nil error a mapper returns,
// marked ErrNotStored; a mapper returning nil leaves the refusal to the
// next, and the write reports it as before. It names the precondition a
// WithGuardedWriteCheck guard records. A nil mapper returns ctx unchanged.
func WithGuardRefusal(ctx context.Context, refused func(context.Context, *WriteGuardRefusedError) error) context.Context {
	if refused == nil {
		return ctx
	}
	existing, _ := ctx.Value(guardRefusalKey{}).([]func(context.Context, *WriteGuardRefusedError) error)
	mappers := append(append([]func(context.Context, *WriteGuardRefusedError) error(nil), existing...), refused)
	return context.WithValue(ctx, guardRefusalKey{}, mappers)
}

// mapGuardRefusal applies ctx's guard refusal mappers (WithGuardRefusal) to
// a proposal's result.
func mapGuardRefusal(ctx context.Context, result sm.Result, err error) (sm.Result, error) {
	if err != nil {
		return result, err
	}
	mappers, _ := ctx.Value(guardRefusalKey{}).([]func(context.Context, *WriteGuardRefusedError) error)
	if len(mappers) == 0 {
		return result, nil
	}
	key, refused := protocol.DecodeGuardRefusal(result.Data)
	if !refused {
		return result, nil
	}
	var wr *WriteGuardRefusedError
	if !errors.As(guardRefusalError(key), &wr) {
		return result, nil
	}
	for _, m := range mappers {
		if mapped := m(ctx, wr); mapped != nil {
			return sm.Result{}, markNotStored(mapped)
		}
	}
	return result, nil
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
// drop fence (see WriteGuard.fenceOnly) and the guard of a guarded write check
// (see WithGuardedWriteCheck) are left off the command, and a write whose
// context carries any other guard is refused.
func guardCommand(ctx context.Context, host Host, shardID uint64, cmd []byte) ([]byte, error) {
	if err := CheckWrite(ctx); err != nil {
		return nil, err
	}
	own := WriteGuardFrom(ctx)
	g := own
	checks, _ := ctx.Value(guardedWriteCheckKey{}).([]func(context.Context) (WriteGuard, error))
	for _, check := range checks {
		checked, err := check(ctx)
		if err != nil {
			return nil, err
		}
		g = g.merge(checked)
	}
	if g.IsZero() {
		return cmd, nil
	}
	if gated, ok := host.(FeatureGatedHost); ok && !gated.FeatureEnabled(shardID, featuregate.GuardedWrites) {
		if own.IsZero() || own.fenceOnly {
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
// proposed to shardID. A guard that already fails is refused before the
// command is proposed (preflightGuard).
func propose(ctx context.Context, host Host, shardID uint64, cmd []byte) (sm.Result, error) {
	guarded, refusal, err := guardAndPreflight(ctx, host, shardID, cmd)
	if err != nil {
		return sm.Result{}, err
	}
	if refusal != nil {
		return mapGuardRefusal(ctx, sm.Result{Data: refusal}, nil)
	}
	result, err := host.SyncPropose(ctx, shardID, guarded)
	return mapGuardRefusal(ctx, result, err)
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
	guarded, refusal, err := guardAndPreflight(ctx, host, shardID, cmd)
	if err != nil {
		return sm.Result{}, err
	}
	if refusal != nil {
		return mapGuardRefusal(ctx, sm.Result{Data: refusal}, nil)
	}
	result, err := host.ProposeWithMode(ctx, shardID, guarded, mode)
	return mapGuardRefusal(ctx, result, err)
}

// guardAndPreflight wraps cmd with ctx's guard (guardCommand) and, when it
// is wrapped, evaluates the guard before the command is proposed
// (preflightGuard). It returns the command to propose, or the refusal the
// state machine would have returned for it.
func guardAndPreflight(ctx context.Context, host Host, shardID uint64, cmd []byte) (guarded, refusal []byte, err error) {
	guarded, err = guardCommand(ctx, host, shardID, cmd)
	if err != nil {
		return nil, nil, err
	}
	if len(guarded) == 0 || guarded[0] != protocol.OpGuarded || bytes.Equal(guarded, cmd) {
		return guarded, nil, nil
	}
	refusal, err = preflightGuard(ctx, host, shardID, guarded)
	if err != nil {
		return nil, nil, err
	}
	return guarded, refusal, nil
}

// errGuardKeyUnreadable refuses a guarded write whose group answers a guard
// key's Get with something other than its value.
var errGuardKeyUnreadable = errors.New("the state machine did not return a guard key's value")

// preflightGuard evaluates a guarded command's compares against shardID's
// committed state, read linearizably (Host.SyncRead of each key, the KV Get
// every guarded state machine answers), and returns the refusal the state
// machine would return for it, or nil when the guard holds.
//
// The apply-time check alone refuses a stale write on every replica, but
// only after its payload is in the group's log: on a shared, node-keyed
// group that is a strict tenant's data on the node-keyed WAL. A guard whose
// compare already fails at the committed index -- a tightening whose epoch
// is committed before the write is proposed -- is refused here, and the
// payload is never proposed. The apply-time check stays: it decides a write
// proposed concurrently with the change.
func preflightGuard(ctx context.Context, host Host, shardID uint64, guarded []byte) ([]byte, error) {
	var readErr error
	read := func(key []byte) ([]byte, error) {
		v, err := host.SyncRead(ctx, shardID, append([]byte(nil), key...))
		// A key the shard does not hold is absent, as the state machine
		// sees it when it applies the guard: the pebble state machine
		// answers its lookup with *kv.KeyNotFoundError, not a nil value
		// (KVService.Get translates the same error), and a create-if-absent
		// guard (Value nil) must hold for it.
		var absent *kv.KeyNotFoundError
		if errors.As(err, &absent) {
			return nil, nil
		}
		if err != nil {
			readErr = err
			return nil, err
		}
		switch b := v.(type) {
		case nil:
			return nil, nil
		case []byte:
			return b, nil
		default:
			readErr = &WriteGuardError{Err: errGuardKeyUnreadable}
			return nil, readErr
		}
	}
	_, refusal, err := protocol.OpenGuarded(guarded[1:], read)
	if readErr != nil {
		return nil, readErr
	}
	if err != nil {
		return nil, &WriteGuardError{Err: err}
	}
	return refusal, nil
}
