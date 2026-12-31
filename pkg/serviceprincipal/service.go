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
	"maps"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The audited actions of the verbs.
const (
	AuditActionCreate                 = "service_principal.create"
	AuditActionRead                   = "service_principal.read"
	AuditActionList                   = "service_principal.list"
	AuditActionDisable                = "service_principal.disable"
	AuditActionDelete                 = "service_principal.delete"
	AuditActionBindCertificate        = "service_principal.bind_certificate"
	AuditActionCreateClientCredential = "service_principal.create_client_credential"
	AuditActionUnbindCredential       = "service_principal.unbind_credential"
)

const (
	auditComponent = "serviceprincipal"
	settleTimeout  = 5 * time.Second
)

// audited records each verb, with the caller's identity. A change is recorded
// before it is made and once more with its outcome; a read is recorded when it
// is done. The outcome of a change of a principal's credentials is stored with
// the change until the log took it: see pendingOutcome. Resolution of a policy's subject reads the store under it and is
// not a verb.
type audited struct {
	Store
	logger audit.AuditLogger
	policy audit.FailurePolicy
	// outcomes is Store where it keeps outcomes, else nil.
	outcomes outcomeStore
	// tenants holds each tenant whose stored outcomes were delivered.
	tenants sync.Map
}

// unboundDeleter deletes a record that holds no credential and refuses any
// other with ErrNoAuditSink, decided on the record the delete removes.
type unboundDeleter interface {
	deleteUnbound(ctx context.Context, id string) (*ServicePrincipal, error)
}

// WithAudit returns store with its verbs recorded on logger. Under
// audit.FailClosed a change whose record cannot be written is refused with
// *audit.GateError and is not made, and so is one of a principal whose record
// still holds an outcome the log does not take. A nil logger, or a store of
// another package, refuses every change of a principal's credentials with
// ErrNoAuditSink.
func WithAudit(store Store, logger audit.AuditLogger, policy audit.FailurePolicy) Store {
	if store == nil {
		return nil
	}
	outcomes, _ := store.(outcomeStore)
	return &audited{Store: store, logger: logger, policy: policy, outcomes: outcomes}
}

func (a *audited) Create(ctx context.Context, req *CreateRequest) (*ServicePrincipal, error) {
	if req == nil || validateName(req.Name) != nil {
		return a.Store.Create(ctx, req)
	}
	a.opened(ctx)
	settle, err := a.begin(ctx, AuditActionCreate, "service_principal", map[string]any{"name": req.Name})
	if err != nil {
		return nil, err
	}
	p, err := a.Store.Create(ctx, req)
	settle(p, err)
	return p, err
}

func (a *audited) Get(ctx context.Context, id string) (*ServicePrincipal, error) {
	a.opened(ctx)
	return a.one(ctx, AuditActionRead)(a.Store.Get(ctx, id))
}

func (a *audited) GetByName(ctx context.Context, name string) (*ServicePrincipal, error) {
	a.opened(ctx)
	return a.one(ctx, AuditActionRead)(a.Store.GetByName(ctx, name))
}

func (a *audited) Disable(ctx context.Context, id string) (*ServicePrincipal, error) {
	return a.change(ctx, AuditActionDisable, id, a.Store.Disable)
}

func (a *audited) Delete(ctx context.Context, id string) (*ServicePrincipal, error) {
	if a.logger == nil {
		// A delete removes the bindings the record holds, so the store
		// decides on the record it removes.
		s, ok := a.Store.(unboundDeleter)
		if !ok {
			return nil, ErrNoAuditSink
		}
		return s.deleteUnbound(ctx, id)
	}
	if a.outcomes == nil || a.policy == audit.FailOpen {
		return a.change(ctx, AuditActionDelete, id, a.Store.Delete)
	}
	return a.change(ctx, AuditActionDelete, id, a.outcomes.deleteSettled)
}

func (a *audited) BindCertificate(ctx context.Context, req *BindCertificateRequest) (*ServicePrincipal, error) {
	if a.logger == nil {
		return nil, ErrNoAuditSink
	}
	if req == nil || validateName(req.Name) != nil {
		return a.Store.BindCertificate(ctx, req)
	}
	issuer, err := normalizeIssuer(req.Issuer)
	if err != nil {
		return nil, err
	}
	attrs := map[string]any{"certificate_name": req.Name, "certificate_issuer": issuer}
	return a.changeCredentials(ctx, AuditActionBindCertificate, req.ID, attrs, func(o *pendingOutcome) (*ServicePrincipal, error) {
		return a.outcomes.bindCertificate(ctx, req, o)
	})
}

func (a *audited) CreateClientCredential(ctx context.Context, id string) (*ClientCredential, error) {
	var made *ClientCredential
	credentialID := uuid.NewString()
	_, err := a.changeCredentials(ctx, AuditActionCreateClientCredential, id, map[string]any{"credential_id": credentialID}, func(o *pendingOutcome) (*ServicePrincipal, error) {
		var err error
		if made, err = a.outcomes.createClientCredential(ctx, id, credentialID, o); err != nil {
			return nil, err
		}
		return made.ServicePrincipal, nil
	})
	return made, err
}

func (a *audited) Unbind(ctx context.Context, id, credentialID string) (*ServicePrincipal, error) {
	return a.changeCredentials(ctx, AuditActionUnbindCredential, id, map[string]any{"credential_id": credentialID}, func(o *pendingOutcome) (*ServicePrincipal, error) {
		return a.outcomes.unbind(ctx, id, credentialID, o)
	})
}

// change records and makes one change of the principal id.
func (a *audited) change(ctx context.Context, action, id string, do func(context.Context, string) (*ServicePrincipal, error)) (*ServicePrincipal, error) {
	if err := a.settleOwed(ctx, id); err != nil {
		return nil, err
	}
	settle, err := a.begin(ctx, action, "service_principal:"+id, nil)
	if err != nil {
		return nil, err
	}
	p, err := do(ctx, id)
	settle(p, err)
	return p, err
}

// begin records that a change is about to be made, under the failure policy,
// and returns the function that records its outcome. The change is decided by
// then, so an outcome that cannot be written is logged and counted.
func (a *audited) begin(ctx context.Context, action, resource string, attrs map[string]any) (func(*ServicePrincipal, error), error) {
	ev := event(ctx, action, tenantid.Normalize(tenant.FromContext(ctx)), resource, maps.Clone(attrs))
	ev.Outcome = audit.OutcomePermitted
	if err := audit.EmitGated(ctx, a.logger, auditComponent, a.policy, ev); err != nil {
		return nil, err
	}
	return func(p *ServicePrincipal, err error) {
		var unknown *StoreError
		switch {
		case errors.As(err, &unknown):
			// The store cannot say whether the write was made.
			ev.Outcome = audit.OutcomeFailure + ":outcome-unknown"
		case err != nil:
			ev.Outcome = audit.OutcomeFailure + ":refused"
		default:
			ev.Outcome, ev.Resource = audit.OutcomeSuccess, "service_principal:"+p.ID
			done := map[string]any{"name": p.Name, "state": string(p.State)}
			maps.Copy(done, attrs)
			ev.Attributes = done
		}
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
		defer cancel()
		audit.EmitBestEffort(sctx, a.logger, auditComponent, ev)
	}, nil
}

func (a *audited) List(ctx context.Context, req *ListRequest) (*ListResponse, error) {
	a.opened(ctx)
	resp, err := a.Store.List(ctx, req)
	if err == nil {
		a.emit(ctx, AuditActionList, tenantid.Normalize(tenant.FromContext(ctx)), "service_principal", map[string]any{"count": len(resp.ServicePrincipals)})
	}
	return resp, err
}

// one records a read of one principal, when it succeeded.
func (a *audited) one(ctx context.Context, action string) func(*ServicePrincipal, error) (*ServicePrincipal, error) {
	return func(p *ServicePrincipal, err error) (*ServicePrincipal, error) {
		if err == nil {
			a.emit(ctx, action, p.TenantID, "service_principal:"+p.ID, map[string]any{"name": p.Name, "state": string(p.State)})
		}
		return p, err
	}
}

func (a *audited) emit(ctx context.Context, action, tenantID, resource string, attrs map[string]any) {
	ev := event(ctx, action, tenantID, resource, attrs)
	ev.Outcome = audit.OutcomeSuccess
	audit.EmitBestEffort(ctx, a.logger, auditComponent, ev)
}

// event is the record of action by the caller, without its outcome.
func event(ctx context.Context, action, tenantID, resource string, attrs map[string]any) audit.AuditEvent {
	return audit.AuditEvent{Actor: actor(ctx), TenantID: tenantID, Resource: resource, Action: action, Attributes: attrs}
}

// actor is the caller the audit log names.
func actor(ctx context.Context) string {
	if id := auth.IdentityFromContext(ctx); id != nil {
		return id.Subject
	}
	return ""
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
// record is the zero ServiceRecord; a read that fails is an error.
func (r subjectResolver) ResolveService(ctx context.Context, tenantID, name string) (abac.ServiceRecord, error) {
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
