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

package serviceprincipal

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The audited actions of the five verbs.
const (
	AuditActionCreate  = "service_principal.create"
	AuditActionRead    = "service_principal.read"
	AuditActionList    = "service_principal.list"
	AuditActionDisable = "service_principal.disable"
	AuditActionDelete  = "service_principal.delete"
)

// audited records each verb a caller completes, with the caller's identity.
// Resolution of a policy's subject reads the store under it and is not a verb.
type audited struct {
	Store
	logger audit.AuditLogger
	// deletes is Store when it keeps the event of a delete with the delete.
	deletes owingStore
}

// owingStore keeps the audit event of a delete in the step that deletes, so
// that the trail gets it although the deleter failed.
type owingStore interface {
	deleteOwing(ctx context.Context, id string, event func(*ServicePrincipal) audit.AuditEvent) (*ServicePrincipal, *owed, error)
	overdue(ctx context.Context) ([]*owed, error)
}

// onceAttr is the attribute of a delete's event that is never the same in two:
// the identifier of the deleted principal.
const onceAttr = "deletion_id"

// WithAudit returns store with every completed create, read, list, disable and
// delete recorded on logger. A nil logger returns store as it is.
func WithAudit(store Store, logger audit.AuditLogger) Store {
	if store == nil || logger == nil {
		return store
	}
	a := &audited{Store: store, logger: logger}
	a.deletes, _ = store.(owingStore)
	return a
}

func (a *audited) Create(ctx context.Context, req *CreateRequest) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionCreate, func() (*ServicePrincipal, error) { return a.Store.Create(ctx, req) })
}

func (a *audited) Get(ctx context.Context, id string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionRead, func() (*ServicePrincipal, error) { return a.Store.Get(ctx, id) })
}

func (a *audited) GetByName(ctx context.Context, name string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionRead, func() (*ServicePrincipal, error) { return a.Store.GetByName(ctx, name) })
}

func (a *audited) Disable(ctx context.Context, id string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionDisable, func() (*ServicePrincipal, error) { return a.Store.Disable(ctx, id) })
}

func (a *audited) Delete(ctx context.Context, id string) (*ServicePrincipal, error) {
	if a.deletes == nil {
		return a.one(ctx, AuditActionDelete, func() (*ServicePrincipal, error) { return a.Store.Delete(ctx, id) })
	}
	who, err := a.actor(ctx)
	if err != nil {
		return nil, err
	}
	a.payOverdue(ctx)
	p, debt, err := a.deletes.deleteOwing(ctx, id, func(p *ServicePrincipal) audit.AuditEvent {
		ev := who.on(AuditActionDelete, p)
		ev.Attributes[onceAttr] = p.ID
		return ev
	})
	if err != nil {
		return nil, err
	}
	a.pay(ctx, debt, false)
	return p, nil
}

// payOverdue writes the events of the tenant's deletes whose deleter did not.
// Its failure fails no verb: the events stay for the next one.
func (a *audited) payOverdue(ctx context.Context) {
	if a.deletes == nil {
		return
	}
	late, err := a.deletes.overdue(ctx)
	if err != nil {
		slog.Warn("serviceprincipal: audit events of deletes not read", "error", err)
	}
	for _, debt := range late {
		a.pay(ctx, debt, true)
	}
}

// pay writes debt's event to every trail and then forgets it. An event a trail
// refused stays owed. again tells that an earlier caller may have written it.
func (a *audited) pay(ctx context.Context, debt *owed, again bool) {
	// The delete is done, so a caller that gave up does not stop its event.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	written := true
	for _, l := range audit.Destinations(a.logger) {
		trail := &onceTrail{AuditLogger: l, again: again}
		audit.EmitBestEffort(ctx, trail, "serviceprincipal", debt.event)
		written = written && !trail.failed
	}
	if !written {
		return
	}
	if err := debt.settle(ctx); err != nil {
		slog.Warn("serviceprincipal: a written audit event stays owed", "resource", debt.event.Resource, "error", err)
	}
}

// onceTrail writes a delete's event to one trail unless the trail has it.
type onceTrail struct {
	audit.AuditLogger
	again  bool
	failed bool
}

func (t *onceTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	err := t.once(ctx, ev)
	t.failed = err != nil
	return err
}

func (t *onceTrail) once(ctx context.Context, ev audit.AuditEvent) error {
	if once, ok := t.AuditLogger.(audit.OnceEmitter); ok {
		_, err := once.EmitOnce(ctx, ev, onceAttr)
		return err
	}
	if t.again {
		page, err := t.Query(ctx, audit.Filter{TenantID: ev.TenantID, Resource: ev.Resource, Action: ev.Action, Limit: 1})
		if err != nil {
			return err
		}
		if page != nil && len(page.Events) > 0 {
			return nil
		}
	}
	return t.AuditLogger.Emit(ctx, ev)
}

func (a *audited) List(ctx context.Context, req *ListRequest) (*ListResponse, error) {
	who, err := a.actor(ctx)
	if err != nil {
		return nil, err
	}
	a.payOverdue(ctx)
	resp, err := a.Store.List(ctx, req)
	if err == nil {
		a.emit(ctx, who.event(AuditActionList, tenantid.Normalize(tenant.FromContext(ctx)), "service_principal",
			map[string]any{"count": len(resp.ServicePrincipals)}))
	}
	return resp, err
}

// one performs a verb on one principal and records it when it succeeded.
func (a *audited) one(ctx context.Context, action string, verb func() (*ServicePrincipal, error)) (*ServicePrincipal, error) {
	who, err := a.actor(ctx)
	if err != nil {
		return nil, err
	}
	a.payOverdue(ctx)
	p, err := verb()
	if err == nil {
		a.emit(ctx, who.on(action, p))
	}
	return p, err
}

func (a *audited) emit(ctx context.Context, ev audit.AuditEvent) {
	audit.EmitBestEffort(ctx, a.logger, "serviceprincipal", ev)
}

// actor is the caller of a verb as its event names it.
type actor struct {
	subject  string
	tenantID string
	// recordID is the identifier of a service principal's record. A name can
	// be another principal's later; the identifier cannot.
	recordID string
}

// actor reads who calls, before the verb can change the caller's own record. A
// verb whose caller cannot be told is refused.
func (a *audited) actor(ctx context.Context) (actor, error) {
	id := auth.IdentityFromContext(ctx)
	if id == nil {
		return actor{}, nil
	}
	who := actor{subject: id.Subject, tenantID: tenantid.Normalize(id.TenantID)}
	name, isService := strings.CutPrefix(id.Subject, auth.ServicePrincipalSubjectPrefix)
	if !isService {
		return who, nil
	}
	// A delegated caller has the tenant it acts in; its principal is the
	// system tenant's.
	if d, ok := auth.DelegationOf(id); ok {
		who.tenantID, name = tenantid.System, d.Principal
	}
	record, err := recordOf(ctx, a.Store, who.tenantID, name)
	if err != nil {
		return actor{}, err
	}
	who.recordID = record.ID
	return who, nil
}

// on is the event of a verb on p.
func (w actor) on(action string, p *ServicePrincipal) audit.AuditEvent {
	return w.event(action, p.TenantID, "service_principal:"+p.ID, map[string]any{"name": p.Name, "state": string(p.State)})
}

func (w actor) event(action, tenantID, resource string, attrs map[string]any) audit.AuditEvent {
	if w.tenantID != "" {
		attrs["actor_tenant"] = w.tenantID
	}
	if w.recordID != "" {
		attrs["actor_id"] = w.recordID
	}
	return audit.AuditEvent{
		Actor:      w.subject,
		TenantID:   tenantID,
		Resource:   resource,
		Action:     action,
		Outcome:    audit.OutcomeSuccess,
		Attributes: attrs,
	}
}

// subjectResolver answers the policy evaluator from the record.
type subjectResolver struct{ store Store }

// NewSubjectResolver resolves a policy's service subjects to the records of
// store. Pass the store without WithAudit: a policy check is not a read by its
// caller.
func NewSubjectResolver(store Store) abac.ServiceResolver {
	if store == nil {
		return nil
	}
	return subjectResolver{store: store}
}

// ResolveService implements abac.ServiceResolver. While the store's marker gate
// is closed it answers the gate's error and reads nothing: a member without the
// markers does not match by records, and all members must decide alike.
func (r subjectResolver) ResolveService(ctx context.Context, tenantID, name string) (abac.ServiceRecord, error) {
	if s, ok := r.store.(*kvStore); ok && s.markerGate != nil {
		if err := s.markerGate(); err != nil {
			return abac.ServiceRecord{}, err
		}
	}
	return recordOf(ctx, r.store, tenantID, name)
}

// recordOf reads the record that holds name in tenantID. A name whose
// last holder was deleted is that holder's identifier, not active, so that a
// deny naming the identifier still applies. Any other name with no record is
// the zero ServiceRecord; a read that fails is an error.
func recordOf(ctx context.Context, store Store, tenantID, name string) (abac.ServiceRecord, error) {
	p, err := store.GetByName(tenant.WithTenantID(ctx, tenantid.Normalize(tenantID)), name)
	if err != nil {
		var deleted *DeletedError
		if errors.As(err, &deleted) {
			return abac.ServiceRecord{ID: deleted.ID}, nil
		}
		var notFound *NotFoundError
		var invalid *ValidationError
		if errors.As(err, &notFound) || errors.As(err, &invalid) {
			return abac.ServiceRecord{}, nil
		}
		return abac.ServiceRecord{}, err
	}
	return abac.ServiceRecord{ID: p.ID, Active: p.Active()}, nil
}
