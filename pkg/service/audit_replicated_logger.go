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
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// ReplicatedLogger implements audit.AuditLogger over the replicated audit
// chain: Emit proposes protocol.OpAuditAppend -- or, once the group enables
// featuregate.VerifiableLog, an append to the tenant's audit instance -- through whichever (Host,
// shardID) the resolver names for the event's tenant, and Query/
// VerifyTenantChain read back through audit.QueryRequest/audit.VerifyRequest
// on the same shard. It is the sink an OptInAuditLogger composes with once a
// tenant's audit entitlement is on
// (docs/audit/architecture.md#cluster-wide-replicated-trail).
//
// A ReplicatedLogger holds no per-tenant state; every call resolves fresh,
// so the entitlement and isolation-mode decisions it depends on are always
// current.
// ungatedHostAppliesAuditInstance reports whether this binary writes a
// single-binary host's audit trail as the tenant's audit instance (the
// AuditAppend sub-type) rather than OpAuditAppend. It is false in a build
// without qrdb_vlog, the verifiable-log feature; the qrdb_vlog build turns
// it on (vlog_database_store.go).
var ungatedHostAppliesAuditInstance = false

type ReplicatedLogger struct {
	resolver AuditShardResolver
}

// Compile-time interface check.
var _ audit.AuditLogger = (*ReplicatedLogger)(nil)

// NewReplicatedLogger returns a ReplicatedLogger resolving shards through
// resolver.
func NewReplicatedLogger(resolver AuditShardResolver) *ReplicatedLogger {
	return &ReplicatedLogger{resolver: resolver}
}

// routingTenant returns the tenant Emit/Query/VerifyTenantChain resolve a
// shard for: TenantID verbatim, or the system tenant for an untenanted
// (platform) event -- "the system tenant's store holds platform events" --
// so a caller never has to know which table segment currently serves no
// tenant at all.
func routingTenant(tenantID string) string {
	if tenantID == "" {
		return tenantid.System
	}
	return tenantID
}

// Emit implements audit.AuditLogger. It resolves ev's tenant to a shard --
// through ResolveAuditAppend when the resolver records routes -- refuses with *AuditFeatureNotActiveError before proposing when
// featuregate.AuditAppend is not yet active there, and otherwise proposes
// protocol.OpAuditAppend and reports whether the record is durable.
//
// ev.Timestamp is set here, by the proposer, when the caller left it zero --
// never by the state machine at apply time, which would fold a different
// value into each replica's chain digest for the same committed entry (see
// pkg/audit.Chain.Append's doc comment).
func (l *ReplicatedLogger) Emit(ctx context.Context, ev audit.AuditEvent) error {
	target := routingTenant(ev.TenantID)
	// The route stays held until the proposal returns, and the guard backs
	// the hold at apply time (holdAuditAppend).
	host, shardID, release, guard, err := l.holdAuditAppend(ctx, target)
	defer release()
	if err != nil {
		return err
	}
	gated, isGated := host.(FeatureGatedHost)
	if isGated && !gated.FeatureEnabled(shardID, featuregate.AuditAppend) {
		return &AuditFeatureNotActiveError{TenantID: target, ShardID: shardID}
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	// The append-once marker changes how apply treats a retried onboarding
	// event, so it rides on the command only once every replica of the group
	// applies it (featuregate.AuditAppendOnce). A caller's marker is never
	// trusted: the gate alone decides.
	ev.AppendOnce = ev.Action == audit.ActionTenantOnboard && (!isGated || gated.FeatureEnabled(shardID, featuregate.AuditAppendOnce))
	// Once the group enables featuregate.VerifiableLogAudit, every event is
	// an AuditAppend to the tenant's audit instance, the log system/audit
	// (docs/databases/architecture.md §7); before, it is OpAuditAppend, and
	// no replica writes a tree node for it. VerifiableLog alone is not
	// enough: a binary that has it but predates the audit instance would
	// refuse the append while its peers chain it. A host that gates nothing
	// is a single-binary composition (a standalone node): every replica is
	// this process, so its trail is the audit instance too once this binary
	// carries the verifiable-log feature (ungatedHostAppliesAuditInstance);
	// a build without it keeps OpAuditAppend.
	var cmd []byte
	instance := ungatedHostAppliesAuditInstance
	if isGated {
		instance = gated.FeatureEnabled(shardID, featuregate.VerifiableLogAudit)
	}
	if instance {
		body, marshalErr := json.Marshal(ev)
		if marshalErr != nil {
			return &EncodeRequestError{Err: marshalErr}
		}
		cmd, err = protocol.EncodeVerifiableLogAuditAppend(vlog.AuditLogID(target), [][]byte{body})
	} else {
		cmd, err = protocol.EncodeAuditAppend(target, ev)
	}
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	result, err := propose(l.auditGuardContext(ctx, target, guard), host, shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	// A refused guard stored nothing: it is reported as the retryable
	// *WriteGuardRefusedError, never as an appended event.
	if key, refused := protocol.DecodeGuardRefusal(result.Data); refused {
		return guardRefusalError(key)
	}
	if _, _, msg, refused := protocol.DecodeLogRefusal(result.Data); refused {
		return &ProposeError{Err: &AuditInstanceRefusedError{TenantID: target, Reason: msg}}
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return &ProposeError{Err: resultErr}
	}
	return nil
}

// auditGuardRefusalMapper is a resolver that names an append's refused
// isolation epoch guard (SystemShardAuditResolver.auditGuardRefusal).
type auditGuardRefusalMapper interface {
	auditGuardRefusal(ctx context.Context, tenantID string, e *WriteGuardRefusedError) error
}

// AppendOnceEnabled reports whether an onboarding event Emit proposes for
// tenantID carries the append-once marker: featuregate.AuditAppendOnce is
// enabled on the group the event routes to, or the host gates nothing. A
// retry of an onboarding append whose outcome was unknown waits for it, so
// the retry cannot append the event twice (TenantOnboardingService).
func (l *ReplicatedLogger) AppendOnceEnabled(ctx context.Context, tenantID string) (bool, error) {
	target := routingTenant(tenantID)
	resolve := l.resolver.ResolveAuditShard
	if appends, ok := l.resolver.(AuditAppendResolver); ok {
		resolve = appends.ResolveAuditAppend
	}
	host, shardID, err := resolve(ctx, target)
	if err != nil {
		return false, err
	}
	gated, isGated := host.(FeatureGatedHost)
	return !isGated || gated.FeatureEnabled(shardID, featuregate.AuditAppendOnce), nil
}

// EmitOnce implements audit.OnceEmitter. On a replicated group it proposes
// protocol.VerifiableLogSubtypeAuditAppendOnce: the state machine appends ev
// to the tenant's audit instance unless the instance already records the
// same keyed event, so two proposals of one tenant_deleted -- a claim holder
// that stalled past its lease and the pass that took the claim over -- apply
// once whichever commits first (go-qrdb#1783). appended reports whether this
// call's proposal was the one that appended. Until every replica of the
// group can apply the sub-type it refuses with *AuditFeatureNotActiveError,
// so the caller retries rather than appending without the state machine's
// check. A single-binary host that writes OpAuditAppend has one writer, this
// process, and decides under onceMu instead.
//
// The append is routed, held and guarded exactly as Emit's is
// (holdAuditAppend, auditGuardContext): a strict tenant's keyed event goes
// to its own home, and one that applies after a strict tightening is
// refused on every replica.
func (l *ReplicatedLogger) EmitOnce(ctx context.Context, ev audit.AuditEvent, attr string) (bool, error) {
	if v, _ := ev.Attributes[attr].(string); attr == "" || v == "" {
		return false, &audit.MissingOnceKeyError{Attr: attr}
	}
	target := routingTenant(ev.TenantID)
	host, shardID, release, guard, err := l.holdAuditAppend(ctx, target)
	if err != nil {
		release()
		return false, err
	}
	gated, isGated := host.(FeatureGatedHost)
	if isGated {
		for _, f := range []feature.Feature{featuregate.AuditAppend, featuregate.VerifiableLogAudit, featuregate.VerifiableLogAuditOnce} {
			if !gated.FeatureEnabled(shardID, f) {
				release()
				return false, &AuditFeatureNotActiveError{TenantID: target, ShardID: shardID}
			}
		}
	} else if !ungatedHostAppliesAuditInstance {
		// emitOnceSingleWriter appends through Emit, which takes its own
		// hold of the route.
		release()
		return l.emitOnceSingleWriter(ctx, ev, attr)
	}
	defer release()
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	body, err := json.Marshal(ev)
	if err != nil {
		return false, &EncodeRequestError{Err: err}
	}
	cmd, err := protocol.EncodeVerifiableLogAuditAppendOnce(vlog.AuditLogID(target), attr, body)
	if err != nil {
		return false, &EncodeRequestError{Err: err}
	}
	result, err := propose(l.auditGuardContext(ctx, target, guard), host, shardID, cmd)
	if err != nil {
		return false, translateProposeError(err)
	}
	// A refused guard stored nothing: it is reported as the retryable
	// *WriteGuardRefusedError, never as an appended event.
	if key, refused := protocol.DecodeGuardRefusal(result.Data); refused {
		return false, guardRefusalError(key)
	}
	if _, _, msg, refused := protocol.DecodeLogRefusal(result.Data); refused {
		return false, &ProposeError{Err: &AuditInstanceRefusedError{TenantID: target, Reason: msg}}
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return false, &ProposeError{Err: resultErr}
	}
	return result.Value != 0, nil
}

// holdAuditAppend resolves the group an audit append for target proposes
// to. A resolver that holds the route (AuditAppendHolder) keeps it held
// until release is called, so a refused append cannot retire the system
// route this one is proposing by, and returns the write guard that backs
// the hold at apply time: on a system route it compares the tenant's
// isolation epochs, so an append that applies after a strict tightening
// wrote its epoch is refused on every replica, whichever node or resolver
// released the route. release is never nil.
func (l *ReplicatedLogger) holdAuditAppend(ctx context.Context, target string) (Host, uint64, func(), WriteGuard, error) {
	if holds, ok := l.resolver.(AuditAppendHolder); ok {
		host, shardID, held, guard, err := holds.HoldAuditAppend(ctx, target)
		if held == nil {
			held = func() {}
		}
		return host, shardID, held, guard, err
	}
	resolve := l.resolver.ResolveAuditShard
	if appends, ok := l.resolver.(AuditAppendResolver); ok {
		resolve = appends.ResolveAuditAppend
	}
	host, shardID, err := resolve(ctx, target)
	return host, shardID, func() {}, WriteGuard{}, err
}

// auditGuardContext carries guard, and the resolver's naming of its
// refusal, on the context an append for target proposes with. The guard backs
// a check already made against a tightening, which is refused until
// featuregate.GuardedWrites is on, so it is carried as a guarded write check
// (WithGuardedWriteCheck): until then the append is proposed without it
// rather than refused.
func (l *ReplicatedLogger) auditGuardContext(ctx context.Context, target string, guard WriteGuard) context.Context {
	if guard.IsZero() {
		return ctx
	}
	ctx = WithGuardedWriteCheck(ctx, func(context.Context) (WriteGuard, error) { return guard, nil })
	if mapper, ok := l.resolver.(auditGuardRefusalMapper); ok {
		ctx = WithGuardRefusal(ctx, func(ctx context.Context, e *WriteGuardRefusedError) error {
			return mapper.auditGuardRefusal(ctx, target, e)
		})
	}
	return ctx
}

// onceMu serializes emitOnceSingleWriter's check and append across every
// ReplicatedLogger of this process.
var onceMu sync.Mutex

// emitOnceSingleWriter is EmitOnce on a single-binary host that writes
// OpAuditAppend: every replica is this process, so a check of the trail and
// the append under one process-wide lock leave one keyed event. The append
// is Emit's, so it is routed, held and guarded as every other event is.
func (l *ReplicatedLogger) emitOnceSingleWriter(ctx context.Context, ev audit.AuditEvent, attr string) (bool, error) {
	onceMu.Lock()
	defer onceMu.Unlock()
	f := audit.Filter{TenantID: ev.TenantID, Resource: ev.Resource, Action: ev.Action}
	want := audit.OnceKey(ev, attr)
	for {
		page, err := l.Query(ctx, f)
		if err != nil {
			return false, err
		}
		for _, have := range page.Events {
			if have.TenantID == ev.TenantID && audit.OnceKey(have, attr) == want {
				return false, nil
			}
		}
		if page.Next == "" {
			break
		}
		f.Cursor = page.Next
	}
	if err := l.Emit(ctx, ev); err != nil {
		return false, err
	}
	return true, nil
}

// Query implements audit.AuditLogger. The caller is responsible for
// confinement (tenant.ConfineAuditFilter) before this is reached; Query
// resolves and reads exactly the tenant f names.
func (l *ReplicatedLogger) Query(ctx context.Context, f audit.Filter) (*audit.Page, error) {
	target := routingTenant(f.TenantID)
	host, shardID, err := l.resolver.ResolveAuditShard(ctx, target)
	if err != nil {
		return nil, err
	}
	result, err := host.SyncRead(ctx, shardID, audit.QueryRequest{TenantID: target, Filter: f})
	if err != nil {
		return nil, l.translateReadError(err)
	}
	page, ok := result.(*audit.Page)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return page, nil
}

// VerifyTenantChain reads tenantID's replicated hash-chain continuity
// report back from whichever shard the resolver names for it -- the
// cluster-wide counterpart to pkg/audit.Verify's node-local file-chain
// check, exposed to auditors on the same transports as Query.
func (l *ReplicatedLogger) VerifyTenantChain(ctx context.Context, tenantID string) (*audit.ChainContinuityReport, error) {
	target := routingTenant(tenantID)
	host, shardID, err := l.resolver.ResolveAuditShard(ctx, target)
	if err != nil {
		return nil, err
	}
	result, err := host.SyncRead(ctx, shardID, audit.VerifyRequest{TenantID: target})
	if err != nil {
		return nil, l.translateReadError(err)
	}
	report, ok := result.(*audit.ChainContinuityReport)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return report, nil
}

// Close implements audit.AuditLogger. ReplicatedLogger owns no resource of
// its own -- the Host it proposes through is owned by whoever built it.
func (l *ReplicatedLogger) Close() error { return nil }

// DestinationID names the replicated trail: one cluster-wide destination,
// the same on every node (audit.IdentifiedDestination).
func (l *ReplicatedLogger) DestinationID() string { return "replicated" }

// translateReadError mirrors LeaseService's: a not-leader read is reported
// as the typed *NotLeaderError every transport already classifies, and
// anything else is an opaque *ReadError.
func (l *ReplicatedLogger) translateReadError(err error) error {
	var nle *quicraft.NotLeaderError
	if errors.As(err, &nle) {
		return &NotLeaderError{
			ShardID:       nle.ShardID,
			LeaderID:      nle.LeaderID,
			LeaderAddress: nle.LeaderAddress,
		}
	}
	return &ReadError{Err: err}
}
