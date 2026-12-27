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
	AuditActionBindRole               = "service_principal.bind_role"
	AuditActionUnbindRole             = "service_principal.unbind_role"
)

// audited records each verb a caller completes, with the caller's identity.
// Resolution of a policy's subject reads the store under it and is not a verb.
type audited struct {
	Store
	logger audit.AuditLogger
}

// WithAudit returns store with every completed verb recorded on logger. A nil logger returns store as it is.
func WithAudit(store Store, logger audit.AuditLogger) Store {
	if store == nil || logger == nil {
		return store
	}
	return &audited{Store: store, logger: logger}
}

func (a *audited) Create(ctx context.Context, req *CreateRequest) (*ServicePrincipal, error) {
	p, err := a.Store.Create(ctx, req)
	if err != nil {
		return p, err
	}
	attrs := map[string]any{"name": p.Name, "state": string(p.State)}
	if p.Management != nil {
		attrs["managed"], attrs["transports"] = true, p.Management.Transports
	}
	a.emit(ctx, AuditActionCreate, p.TenantID, "service_principal:"+p.ID, attrs)
	return p, nil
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

func (a *audited) BindCertificate(ctx context.Context, req *BindCertificateRequest) (*ServicePrincipal, error) {
	p, err := a.Store.BindCertificate(ctx, req)
	if err == nil {
		c := p.certificate(strings.ToLower(req.Issuer), req.Name)
		a.credential(ctx, AuditActionBindCertificate, p, map[string]any{"credential_id": c.ID, "certificate_name": c.Name, "certificate_issuer": c.Issuer})
	}
	return p, err
}

func (a *audited) CreateClientCredential(ctx context.Context, id string) (*ClientCredential, error) {
	made, err := a.Store.CreateClientCredential(ctx, id)
	if err == nil {
		a.credential(ctx, AuditActionCreateClientCredential, made.ServicePrincipal, map[string]any{"credential_id": made.CredentialID})
	}
	return made, err
}

func (a *audited) Unbind(ctx context.Context, id, credentialID string) (*ServicePrincipal, error) {
	p, err := a.Store.Unbind(ctx, id, credentialID)
	if err == nil {
		a.credential(ctx, AuditActionUnbindCredential, p, map[string]any{"credential_id": credentialID})
	}
	return p, err
}

func (a *audited) BindRole(ctx context.Context, id, roleID string, authorize RoleAuthorizer) (*ServicePrincipal, error) {
	p, err := a.Store.BindRole(ctx, id, roleID, authorize)
	return p, a.role(ctx, AuditActionBindRole, id, roleID, p, err)
}

func (a *audited) UnbindRole(ctx context.Context, id, roleID string, authorize RoleAuthorizer) (*ServicePrincipal, error) {
	p, err := a.Store.UnbindRole(ctx, id, roleID, authorize)
	return p, a.role(ctx, AuditActionUnbindRole, id, roleID, p, err)
}

// role records a verb on one role binding, and a refusal of anyone but the
// creator of a managed principal. It returns err.
func (a *audited) role(ctx context.Context, action, id, roleID string, p *ServicePrincipal, err error) error {
	attrs := map[string]any{"role_id": roleID}
	var managed *ManagedError
	switch {
	case err == nil:
		attrs["name"] = p.Name
		a.emit(ctx, action, p.TenantID, "service_principal:"+p.ID, attrs)
	case errors.As(err, &managed):
		attrs["reason"] = managed.Error()
		a.emitOutcome(ctx, action, tenantid.Normalize(tenant.FromContext(ctx)), "service_principal:"+id, audit.OutcomeDenied, attrs)
	}
	return err
}

// credential records a verb on one credential of p.
func (a *audited) credential(ctx context.Context, action string, p *ServicePrincipal, attrs map[string]any) {
	attrs["name"] = p.Name
	a.emit(ctx, action, p.TenantID, "service_principal:"+p.ID, attrs)
}

func (a *audited) List(ctx context.Context, req *ListRequest) (*ListResponse, error) {
	resp, err := a.Store.List(ctx, req)
	if err == nil {
		a.emit(ctx, AuditActionList, tenantid.Normalize(tenant.FromContext(ctx)), "service_principal", map[string]any{"count": len(resp.ServicePrincipals)})
	}
	return resp, err
}

// one records a verb on one principal, when it succeeded.
func (a *audited) one(ctx context.Context, action string) func(*ServicePrincipal, error) (*ServicePrincipal, error) {
	return func(p *ServicePrincipal, err error) (*ServicePrincipal, error) {
		if err == nil {
			a.emit(ctx, action, p.TenantID, "service_principal:"+p.ID, map[string]any{"name": p.Name, "state": string(p.State)})
		}
		return p, err
	}
}

func (a *audited) emit(ctx context.Context, action, tenantID, resource string, attrs map[string]any) {
	a.emitOutcome(ctx, action, tenantID, resource, audit.OutcomeSuccess, attrs)
}

func (a *audited) emitOutcome(ctx context.Context, action, tenantID, resource, outcome string, attrs map[string]any) {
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
	return abac.ServiceRecord{ID: p.ID, Active: p.Active(), Managed: p.Management != nil}, nil
}
