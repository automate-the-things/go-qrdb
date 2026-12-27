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
}

// WithAudit returns store with every completed create, read, list, disable and
// delete recorded on logger. A nil logger returns store as it is.
func WithAudit(store Store, logger audit.AuditLogger) Store {
	if store == nil || logger == nil {
		return store
	}
	return &audited{Store: store, logger: logger}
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
	return a.one(ctx, AuditActionDelete, func() (*ServicePrincipal, error) { return a.Store.Delete(ctx, id) })
}

func (a *audited) List(ctx context.Context, req *ListRequest) (*ListResponse, error) {
	who, err := a.actor(ctx)
	if err != nil {
		return nil, err
	}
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

// ResolveService implements abac.ServiceResolver.
func (r subjectResolver) ResolveService(ctx context.Context, tenantID, name string) (abac.ServiceRecord, error) {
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
