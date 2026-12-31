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
	"time"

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
// is done. Resolution of a policy's subject reads the store under it and is
// not a verb.
type audited struct {
	Store
	logger audit.AuditLogger
	policy audit.FailurePolicy
}

// unboundDeleter deletes a record that holds no credential and refuses any
// other with ErrNoAuditSink, decided on the record the delete removes.
type unboundDeleter interface {
	deleteUnbound(ctx context.Context, id string) (*ServicePrincipal, error)
}

// WithAudit returns store with its verbs recorded on logger. Under
// audit.FailClosed a change whose record cannot be written is refused with
// *audit.GateError and is not made. A nil logger refuses every change of a
// principal's credentials with ErrNoAuditSink.
func WithAudit(store Store, logger audit.AuditLogger, policy audit.FailurePolicy) Store {
	if store == nil {
		return nil
	}
	return &audited{Store: store, logger: logger, policy: policy}
}

func (a *audited) Create(ctx context.Context, req *CreateRequest) (*ServicePrincipal, error) {
	if req == nil || validateName(req.Name) != nil {
		return a.Store.Create(ctx, req)
	}
	settle, err := a.begin(ctx, AuditActionCreate, "service_principal", map[string]any{"name": req.Name})
	if err != nil {
		return nil, err
	}
	p, err := a.Store.Create(ctx, req)
	settle(p, nil, err)
	return p, err
}

func (a *audited) Get(ctx context.Context, id string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionRead)(a.Store.Get(ctx, id))
}

func (a *audited) GetByName(ctx context.Context, name string) (*ServicePrincipal, error) {
	return a.one(ctx, AuditActionRead)(a.Store.GetByName(ctx, name))
}

func (a *audited) Disable(ctx context.Context, id string) (*ServicePrincipal, error) {
	return a.change(ctx, AuditActionDisable, id, nil, func() (*ServicePrincipal, map[string]any, error) {
		p, err := a.Store.Disable(ctx, id)
		return p, nil, err
	})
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
	return a.change(ctx, AuditActionDelete, id, nil, func() (*ServicePrincipal, map[string]any, error) {
		p, err := a.Store.Delete(ctx, id)
		return p, nil, err
	})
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
	return a.change(ctx, AuditActionBindCertificate, req.ID, attrs, func() (*ServicePrincipal, map[string]any, error) {
		p, err := a.Store.BindCertificate(ctx, req)
		if err != nil {
			return nil, nil, err
		}
		return p, map[string]any{"credential_id": p.certificate(issuer, req.Name).ID}, nil
	})
}

func (a *audited) CreateClientCredential(ctx context.Context, id string) (*ClientCredential, error) {
	if a.logger == nil {
		return nil, ErrNoAuditSink
	}
	var made *ClientCredential
	_, err := a.change(ctx, AuditActionCreateClientCredential, id, nil, func() (*ServicePrincipal, map[string]any, error) {
		var err error
		if made, err = a.Store.CreateClientCredential(ctx, id); err != nil {
			return nil, nil, err
		}
		return made.ServicePrincipal, map[string]any{"credential_id": made.CredentialID}, nil
	})
	return made, err
}

func (a *audited) Unbind(ctx context.Context, id, credentialID string) (*ServicePrincipal, error) {
	if a.logger == nil {
		return nil, ErrNoAuditSink
	}
	return a.change(ctx, AuditActionUnbindCredential, id, map[string]any{"credential_id": credentialID}, func() (*ServicePrincipal, map[string]any, error) {
		p, err := a.Store.Unbind(ctx, id, credentialID)
		return p, nil, err
	})
}

// change records and makes one change of the principal id. do returns the
// attributes only the made change has.
func (a *audited) change(ctx context.Context, action, id string, attrs map[string]any, do func() (*ServicePrincipal, map[string]any, error)) (*ServicePrincipal, error) {
	settle, err := a.begin(ctx, action, "service_principal:"+id, attrs)
	if err != nil {
		return nil, err
	}
	p, made, err := do()
	settle(p, made, err)
	return p, err
}

// begin records that a change is about to be made, under the failure policy,
// and returns the function that records its outcome. The change is decided by
// then, so an outcome that cannot be written is logged and counted.
func (a *audited) begin(ctx context.Context, action, resource string, attrs map[string]any) (func(*ServicePrincipal, map[string]any, error), error) {
	ev := event(ctx, action, tenantid.Normalize(tenant.FromContext(ctx)), resource, maps.Clone(attrs))
	ev.Outcome = audit.OutcomePermitted
	if err := audit.EmitGated(ctx, a.logger, auditComponent, a.policy, ev); err != nil {
		return nil, err
	}
	return func(p *ServicePrincipal, made map[string]any, err error) {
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
			maps.Copy(done, made)
			ev.Attributes = done
		}
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
		defer cancel()
		audit.EmitBestEffort(sctx, a.logger, auditComponent, ev)
	}, nil
}

func (a *audited) List(ctx context.Context, req *ListRequest) (*ListResponse, error) {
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
	var actor string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor = id.Subject
	}
	return audit.AuditEvent{Actor: actor, TenantID: tenantID, Resource: resource, Action: action, Attributes: attrs}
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
