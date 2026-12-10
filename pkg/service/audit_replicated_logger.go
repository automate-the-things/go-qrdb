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
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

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
	// homes serves a tenant's audit instance where no group does
	// (SetAuditHomeStores); nil leaves such a tenant refused.
	homes atomic.Pointer[auditHomeStoresRef]
}

// AuditHomeStores serves a tenant's audit instance from the tenant's own
// store on a node where no home group serves the tenant: a standalone
// node, whose isolated tenant keeps its audit chain in its barrier log store
// (row #1729: no tenant's audit chain lives on the system shard). The
// qrdb_vlog log service implements it over the one store it reads the
// tenant's audit log from, so the logger and the log service write and read
// a single chain.
type AuditHomeStores interface {
	// ProposeAudit applies cmd, an encoded verifiable-log audit append, to
	// tenantID's audit instance in its home store.
	ProposeAudit(ctx context.Context, tenantID string, cmd []byte) (sm.Result, error)
	// ReadAudit answers an audit.QueryRequest or audit.VerifyRequest from
	// tenantID's audit instance in its home store.
	ReadAudit(ctx context.Context, tenantID string, req interface{}) (interface{}, error)
}

type auditHomeStoresRef struct{ stores AuditHomeStores }

// SetAuditHomeStores attaches the home stores that serve a tenant's audit
// instance when the resolver finds no home group for it (it answers
// *BarrierStoreUnavailableError). A nil homes detaches them.
func (l *ReplicatedLogger) SetAuditHomeStores(homes AuditHomeStores) {
	if homes == nil {
		l.homes.Store(nil)
		return
	}
	l.homes.Store(&auditHomeStoresRef{stores: homes})
}

// homeStores turns a resolver error into the attached home stores when the
// error says no group serves the tenant on this node and stores are attached;
// otherwise it returns err. A nil err returns nil, nil: a group serves the
// tenant.
func (l *ReplicatedLogger) homeStores(err error) (AuditHomeStores, error) {
	if err == nil {
		return nil, nil
	}
	var unavailable *BarrierStoreUnavailableError
	if ref := l.homes.Load(); ref != nil && errors.As(err, &unavailable) {
		return ref.stores, nil
	}
	return nil, err
}

// proposeAudit applies cmd to target's audit instance: in its home store when
// home is set, otherwise as a proposal to shardID on host.
func proposeAudit(ctx context.Context, home AuditHomeStores, target string, host Host, shardID uint64, cmd []byte) (sm.Result, error) {
	if home != nil {
		return home.ProposeAudit(ctx, target, cmd)
	}
	result, err := propose(ctx, host, shardID, cmd)
	if err != nil {
		return sm.Result{}, translateProposeError(err)
	}
	return result, nil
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

// Emit implements audit.AuditLogger. It resolves ev's tenant to a shard,
// refuses with *AuditFeatureNotActiveError before proposing when
// featuregate.AuditAppend is not yet active there, and otherwise proposes
// protocol.OpAuditAppend and reports whether the record is durable.
//
// ev.Timestamp is set here, by the proposer, when the caller left it zero --
// never by the state machine at apply time, which would fold a different
// value into each replica's chain digest for the same committed entry (see
// pkg/audit.Chain.Append's doc comment).
func (l *ReplicatedLogger) Emit(ctx context.Context, ev audit.AuditEvent) error {
	target := routingTenant(ev.TenantID)
	host, shardID, err := l.resolver.ResolveAuditShard(ctx, target)
	home, err := l.homeStores(err)
	if err != nil {
		return err
	}
	gated, isGated := host.(FeatureGatedHost)
	if home != nil {
		// A tenant's home store is this process's own: it gates nothing.
		isGated = false
	}
	if isGated && !gated.FeatureEnabled(shardID, featuregate.AuditAppend) {
		return &AuditFeatureNotActiveError{TenantID: target, ShardID: shardID}
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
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
	// A home store holds only the audit instance (it applies verifiable-log
	// commands alone), so its trail is always the instance.
	instance := ungatedHostAppliesAuditInstance || home != nil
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
	result, err := proposeAudit(ctx, home, target, host, shardID, cmd)
	if err != nil {
		return err
	}
	if _, _, msg, refused := protocol.DecodeLogRefusal(result.Data); refused {
		return &ProposeError{Err: &AuditInstanceRefusedError{TenantID: target, Reason: msg}}
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return &ProposeError{Err: resultErr}
	}
	return nil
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
func (l *ReplicatedLogger) EmitOnce(ctx context.Context, ev audit.AuditEvent, attr string) (bool, error) {
	if v, _ := ev.Attributes[attr].(string); attr == "" || v == "" {
		return false, &audit.MissingOnceKeyError{Attr: attr}
	}
	target := routingTenant(ev.TenantID)
	host, shardID, err := l.resolver.ResolveAuditShard(ctx, target)
	home, err := l.homeStores(err)
	if err != nil {
		return false, err
	}
	gated, isGated := host.(FeatureGatedHost)
	if home != nil {
		// A home store holds only the audit instance, which applies the
		// keyed append itself: no single-writer emulation, no gate.
		isGated = false
	}
	if isGated {
		for _, f := range []feature.Feature{featuregate.AuditAppend, featuregate.VerifiableLogAudit, featuregate.VerifiableLogAuditOnce} {
			if !gated.FeatureEnabled(shardID, f) {
				return false, &AuditFeatureNotActiveError{TenantID: target, ShardID: shardID}
			}
		}
	} else if home == nil && !ungatedHostAppliesAuditInstance {
		return l.emitOnceSingleWriter(ctx, ev, attr)
	}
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
	result, err := proposeAudit(ctx, home, target, host, shardID, cmd)
	if err != nil {
		return false, err
	}
	if _, _, msg, refused := protocol.DecodeLogRefusal(result.Data); refused {
		return false, &ProposeError{Err: &AuditInstanceRefusedError{TenantID: target, Reason: msg}}
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return false, &ProposeError{Err: resultErr}
	}
	return result.Value != 0, nil
}

// onceMu serializes emitOnceSingleWriter's check and append across every
// ReplicatedLogger of this process.
var onceMu sync.Mutex

// emitOnceSingleWriter is EmitOnce on a single-binary host that writes
// OpAuditAppend: every replica is this process, so a check of the trail and
// the append under one process-wide lock leave one keyed event.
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
	result, err := l.readAudit(ctx, target, audit.QueryRequest{TenantID: target, Filter: f})
	if err != nil {
		return nil, err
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
	result, err := l.readAudit(ctx, target, audit.VerifyRequest{TenantID: target})
	if err != nil {
		return nil, err
	}
	report, ok := result.(*audit.ChainContinuityReport)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return report, nil
}

// readAudit answers req for target from the group the resolver names, or
// from target's home store when no group serves it on this node.
func (l *ReplicatedLogger) readAudit(ctx context.Context, target string, req interface{}) (interface{}, error) {
	host, shardID, err := l.resolver.ResolveAuditShard(ctx, target)
	home, err := l.homeStores(err)
	if err != nil {
		return nil, err
	}
	if home != nil {
		return home.ReadAudit(ctx, target, req)
	}
	result, err := host.SyncRead(ctx, shardID, req)
	if err != nil {
		return nil, l.translateReadError(err)
	}
	return result, nil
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
