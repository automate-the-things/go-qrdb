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

// audited records each verb a caller completes, and each write whose outcome the
// store could not tell, with the caller's identity.
// Resolution of a policy's subject reads the store under it and is not a verb.
type audited struct {
	Store
	logger audit.AuditLogger
}

// WithAudit returns store with every completed create, read, list, disable and
// delete recorded on logger. A write that failed and may stand all the same is
// recorded with the outcome "failure:outcome unknown", never as done. With
// a nil logger no verb can be recorded, so the
// store it returns refuses each with *AuditRequiredError. A nil store returns
// nil.
func WithAudit(store Store, logger audit.AuditLogger) Store {
	switch {
	case store == nil:
		return nil
	case logger == nil:
		return unaudited{}
	}
	return &audited{Store: store, logger: logger}
}

// unaudited refuses every verb: there is no logger to record it on.
type unaudited struct{}

func (unaudited) Create(context.Context, *CreateRequest) (*ServicePrincipal, error) {
	return nil, &AuditRequiredError{}
}

func (unaudited) Get(context.Context, string) (*ServicePrincipal, error) {
	return nil, &AuditRequiredError{}
}

func (unaudited) GetByName(context.Context, string) (*ServicePrincipal, error) {
	return nil, &AuditRequiredError{}
}

func (unaudited) List(context.Context, *ListRequest) (*ListResponse, error) {
	return nil, &AuditRequiredError{}
}

func (unaudited) Disable(context.Context, string) (*ServicePrincipal, error) {
	return nil, &AuditRequiredError{}
}

func (unaudited) Delete(context.Context, string) (*ServicePrincipal, error) {
	return nil, &AuditRequiredError{}
}

func (a *audited) Create(ctx context.Context, req *CreateRequest) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionCreate)(a.Store.Create(ctx, req))
}

func (a *audited) Get(ctx context.Context, id string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionRead)(a.Store.Get(ctx, id))
}

func (a *audited) GetByName(ctx context.Context, name string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionRead)(a.Store.GetByName(ctx, name))
}

func (a *audited) Disable(ctx context.Context, id string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionDisable)(a.Store.Disable(ctx, id))
}

func (a *audited) Delete(ctx context.Context, id string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionDelete)(a.Store.Delete(ctx, id))
}

func (a *audited) List(ctx context.Context, req *ListRequest) (*ListResponse, error) {
	resp, err := a.Store.List(ctx, req)
	if err == nil {
		a.emit(ctx, AuditActionList, tenantid.Normalize(tenant.FromContext(ctx)), "service_principal", audit.OutcomeSuccess, map[string]any{"count": len(resp.ServicePrincipals)})
	}
	return resp, err
}

// one records a verb on one principal, when it succeeded or may have.
func (a *audited) one(ctx context.Context, action string) func(*ServicePrincipal, error) (*ServicePrincipal, error) {
	return func(p *ServicePrincipal, err error) (*ServicePrincipal, error) {
		var failed *StoreError
		switch {
		case err == nil:
			a.emit(ctx, action, p.TenantID, "service_principal:"+p.ID, audit.OutcomeSuccess, map[string]any{"name": p.Name, "state": string(p.State)})
		case errors.As(err, &failed) && failed.unsettled != nil:
			u := failed.unsettled
			a.emit(ctx, action, u.TenantID, "service_principal:"+u.ID, audit.OutcomeFailure+":outcome unknown", map[string]any{"name": u.Name})
		}
		return p, err
	}
}

func (a *audited) emit(ctx context.Context, action, tenantID, resource string, outcome string, attrs map[string]any) {
	var actor string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor = id.Subject
	}
	audit.EmitBestEffort(ctx, a.logger, "serviceprincipal", audit.AuditEvent{
		Actor:      actor,
		TenantID:   tenantID,
		Resource:   resource,
		Action:     action,
		Outcome:    outcome,
		Attributes: attrs,
	})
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

// ResolveService reads the record that holds name in tenantID. A name with no
// record is the zero ServiceRecord; a read that fails is an error. While the
// store's feature gate is closed it answers the gate's error and reads nothing:
// a member without the feature does not match by records, and all members must
// decide alike. An empty name asks the gate alone.
func (r subjectResolver) ResolveService(ctx context.Context, tenantID, name string) (abac.ServiceRecord, error) {
	if s, ok := r.store.(*kvStore); ok && s.gate != nil {
		if err := s.gate(); err != nil {
			return abac.ServiceRecord{}, err
		}
	}
	if name == "" {
		return abac.ServiceRecord{}, nil
	}
	p, err := r.store.GetByName(tenant.WithTenantID(ctx, tenantid.Normalize(tenantID)), name)
	if err != nil {
		var notFound *NotFoundError
		var invalid *ValidationError
		if errors.As(err, &notFound) || errors.As(err, &invalid) {
			return abac.ServiceRecord{}, nil
		}
		return abac.ServiceRecord{}, err
	}
	return abac.ServiceRecord{ID: p.ID, Active: p.Active()}, nil
}
