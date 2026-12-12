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
	"errors"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/certenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// ErrRegistrationClosed is the ONE answer Register gives a tenant that
// does not admit self sign-up: an unknown tenant, a tenant that is not
// active, and a tenant whose effective registration mode is invite_only
// all get it, so an unauthenticated caller learns nothing about which
// tenants exist. A throttled source or tenant gets it too.
var ErrRegistrationClosed = errors.New("service: registration is closed")

// ActionUserRegistered is the audit action of a self-registered account.
const ActionUserRegistered = "user.registered"

// RegistrationRequest is an unauthenticated caller's request for an
// account of their own in a tenant (the public Register verb). It carries
// no roles, permissions or tenant-admin flags: self sign-up cannot assign
// privilege.
type RegistrationRequest struct {
	// TenantID names the tenant to register in. Required.
	TenantID string
	// Username is the new account's name. Required.
	Username string
	// Email and Name are optional profile fields.
	Email string
	Name  string
	// CSRPEM is a PKCS#10 request over the caller's key. Required: it
	// proves the caller holds the key the certificate is issued for.
	CSRPEM []byte
	// CertPEM and ChainPEM, when given, are a bring-your-own certificate
	// over the CSR's key and its chain, verified against the tenant's
	// trust anchors instead of issuing one.
	CertPEM  []byte
	ChainPEM []byte
}

// RegistrationDecision is a RegistrationGate's verdict on a request it
// admits.
type RegistrationDecision struct {
	// Pending creates the account pending, with no credential bound. The
	// composer activates it once its own check completes: InviteUser on
	// the pending account re-invites it, and the user redeems that
	// invitation.
	Pending bool
}

// RegistrationGate is consulted by Register before an account is created.
// A composer uses it for checks go-qrdb does not own: email or phone
// verification, CAPTCHA, billing. It can deny a request (any error) or
// make the account pending, but it cannot open a tenant whose mode is
// invite_only: the mode is checked first. A nil gate admits every request
// the tenant's mode allows.
type RegistrationGate interface {
	AdmitRegistration(ctx context.Context, req RegistrationRequest) (RegistrationDecision, error)
}

// RegistrationDeniedError wraps a RegistrationGate's denial.
type RegistrationDeniedError struct {
	Err error
}

// Error describes the denial.
func (e *RegistrationDeniedError) Error() string {
	if e.Err == nil {
		return "service: registration denied"
	}
	return "service: registration denied: " + e.Err.Error()
}

// Unwrap returns the gate's error.
func (e *RegistrationDeniedError) Unwrap() error { return e.Err }

// RegistrationResult is the outcome of a Register call.
type RegistrationResult struct {
	UserID   uint64
	Username string
	TenantID string
	// Pending reports that the gate made the account pending: no
	// credential is bound and Certificate is nil.
	Pending bool
	// Certificate is the credential bound to the new account, as
	// RedeemInvitation returns it. Nil when Pending.
	Certificate *EnrolledCertificate
}

// RegistrationServicer is the public Register verb.
type RegistrationServicer interface {
	Register(ctx context.Context, req *RegistrationRequest) (*RegistrationResult, error)
	// NodeDefault is auth.registration_mode, the mode of every tenant
	// without its own: GetTenantRegistrationMode resolves against it.
	NodeDefault() tenant.RegistrationMode
}

// RegistrationNodeDefault is r's node default, invite_only when r is nil:
// a transport built without the Register verb reports the closed default.
func RegistrationNodeDefault(r RegistrationServicer) tenant.RegistrationMode {
	if r == nil {
		return tenant.RegistrationModeInviteOnly
	}
	return r.NodeDefault()
}

// RegistrationDeps are the collaborators of a RegistrationService.
type RegistrationDeps struct {
	// Invitations supplies the account, certificate, trust-anchor, tenant,
	// audit and pre-auth rate-limit collaborators; Register shares its
	// credential code with RedeemInvitation. Required.
	Invitations *InvitationService
	// NodeDefault is auth.registration_mode, the mode of every tenant that
	// has none of its own. Anything but open is invite_only.
	NodeDefault tenant.RegistrationMode
	// Gate is the composer's RegistrationGate; nil admits every request
	// the tenant's mode allows.
	Gate RegistrationGate
}

// RegistrationService implements the public Register verb. It is the only
// place a registration mode is read for account creation: the transports
// call it and decide nothing themselves.
type RegistrationService struct {
	inv         *InvitationService
	nodeDefault tenant.RegistrationMode
	gate        RegistrationGate
}

var _ RegistrationServicer = (*RegistrationService)(nil)

// NewRegistrationService builds a RegistrationService.
func NewRegistrationService(deps RegistrationDeps) *RegistrationService {
	return &RegistrationService{inv: deps.Invitations, nodeDefault: deps.NodeDefault, gate: deps.Gate}
}

// NodeDefault is the node default registration mode: open or invite_only.
func (s *RegistrationService) NodeDefault() tenant.RegistrationMode {
	if s != nil && s.nodeDefault == tenant.RegistrationModeOpen {
		return tenant.RegistrationModeOpen
	}
	return tenant.RegistrationModeInviteOnly
}

// WithRegistrationGate installs the composer's gate, replacing any
// earlier one, and returns s.
func (s *RegistrationService) WithRegistrationGate(g RegistrationGate) *RegistrationService {
	s.gate = g
	return s
}

// Register creates the caller's own account in an open tenant: exactly the
// tenant's built-in user role, under the tenant user quota, with its
// credential set as RedeemInvitation sets one, and a user.registered audit
// record. An unknown, inactive or invite_only tenant is
// ErrRegistrationClosed; a gate denial is *RegistrationDeniedError.
func (s *RegistrationService) Register(ctx context.Context, req *RegistrationRequest) (*RegistrationResult, error) {
	inv := s.inv
	if inv == nil || inv.users == nil {
		return nil, &CertEnrollmentNotConfiguredError{Capability: "user accounts"}
	}
	if inv.tenants == nil {
		return nil, &CertEnrollmentNotConfiguredError{Capability: "tenants"}
	}
	if req == nil || req.TenantID == "" {
		return nil, &InvitationFieldError{Field: "tenant_id", Reason: "is required"}
	}
	if req.Username == "" {
		return nil, &InvitationFieldError{Field: "username", Reason: "is required"}
	}
	if len(req.CSRPEM) == 0 {
		return nil, &InvitationFieldError{Field: "csr_pem", Reason: "is required: it proves the caller holds the key"}
	}
	// The tenant id is the caller's choice and nothing vouches for it: it
	// is judged before anything is keyed by it, and every way it can fail
	// gets the same answer.
	if tenant.ValidateTenantIDShape(req.TenantID) != nil || !inv.allowSource(ctx) {
		return nil, ErrRegistrationClosed
	}
	if !s.open(ctx, req.TenantID) || !inv.allowTenant(req.TenantID) {
		return nil, ErrRegistrationClosed
	}

	byoc := len(req.CertPEM) > 0
	if !byoc && inv.certs == nil {
		return nil, &CertEnrollmentNotConfiguredError{Capability: "certificate issuance"}
	}
	if byoc && inv.anchors == nil {
		return nil, &CertEnrollmentNotConfiguredError{Capability: "trust anchors"}
	}
	pub, err := cert.ParseCSR(req.CSRPEM)
	if err != nil {
		return nil, err
	}
	thumbprint, err := user.PublicKeySPKIThumbprint(pub)
	if err != nil {
		return nil, err
	}

	// Every lookup below is confined to the named tenant: the caller is not
	// authenticated, and an unbound context resolves as the system tenant.
	ctx = tenant.WithTenantID(ctx, req.TenantID)

	var decision RegistrationDecision
	if s.gate != nil {
		decision, err = s.gate.AdmitRegistration(ctx, *req)
		if err != nil {
			return nil, &RegistrationDeniedError{Err: err}
		}
	}
	if err := inv.keyIsFree(ctx, thumbprint); err != nil {
		return nil, err
	}
	var verified *certenroll.BYOC
	if byoc {
		verified, err = certenroll.VerifyBYOC(ctx, inv.anchors, req.TenantID, req.Username, req.CertPEM, req.ChainPEM, inv.trustDomain, inv.now())
		if err != nil {
			return nil, err
		}
		if verified.Thumbprint != thumbprint {
			return nil, &InvitationFieldError{Field: "csr_pem", Reason: "is not over the certificate's key"}
		}
	}

	// CreateUser enforces the tenant's user quota.
	created, err := inv.users.CreateUser(ctx, &user.CreateUserRequest{
		Username:             req.Username,
		Email:                req.Email,
		Name:                 req.Name,
		TenantID:             req.TenantID,
		RoleIDs:              []string{role.SystemRoleID(req.TenantID, role.RoleNameUser)},
		WithoutEmailLoginKey: req.Email == "",
		Pending:              true,
	})
	if err != nil {
		return nil, err
	}
	res := &RegistrationResult{UserID: created.ID, Username: created.Username, TenantID: req.TenantID, Pending: decision.Pending}
	if decision.Pending {
		s.emitRegistered(ctx, req.TenantID, created, true)
		return res, nil
	}

	ev := certEnrollmentEvent(ctx, req.TenantID, ActionCertEnroll, map[string]any{
		"username": created.Username,
		"via":      "registration",
	})
	if err := gateCertAuditOn(ctx, inv.audit, inv.auditPolicy, ev); err != nil {
		return nil, s.undo(ctx, created, err)
	}
	enrolled, err := inv.bindCredential(ctx, req.TenantID, created, thumbprint, req.CSRPEM, verified, ev)
	if err != nil {
		return nil, s.undo(ctx, created, err)
	}
	settleCertAuditOn(ctx, inv.audit, ev, nil)
	s.emitRegistered(ctx, req.TenantID, created, false)
	res.Certificate = enrolled
	return res, nil
}

// open reports whether tenantID admits self sign-up: it exists, is active,
// and its effective registration mode is open. The system tenant never
// does. Any failure to read the record is "no".
func (s *RegistrationService) open(ctx context.Context, tenantID string) bool {
	if tenantid.IsSystem(tenantID) {
		return false
	}
	info, err := s.inv.tenants.GetTenant(ctx, tenantID)
	if err != nil || info == nil || !info.Status.IsActive() {
		return false
	}
	return tenant.EffectiveRegistrationMode(tenantID, info.RegistrationMode, s.nodeDefault) == tenant.RegistrationModeOpen
}

// undo deletes an account Register created but could not finish, detached
// from the request so a caller that gave up does not leave it behind.
func (s *RegistrationService) undo(ctx context.Context, created *user.User, err error) error {
	if derr := s.inv.users.DeleteUser(context.WithoutCancel(ctx), created.ID); derr != nil {
		return &InvitationUndoFailedError{UserID: created.ID, Err: err, UndoErr: derr}
	}
	return err
}

func (s *RegistrationService) emitRegistered(ctx context.Context, tenantID string, u *user.User, pending bool) {
	if s.inv.audit == nil {
		return
	}
	audit.EmitBestEffort(ctx, s.inv.audit, "registration", audit.AuditEvent{
		Actor:    u.Username,
		TenantID: tenantID,
		Resource: "user:" + strconv.FormatUint(u.ID, 10),
		Action:   ActionUserRegistered,
		Outcome:  audit.OutcomeSuccess,
		Attributes: map[string]any{
			"tenant_id": tenantID,
			"username":  u.Username,
			"user_id":   u.ID,
			"pending":   pending,
		},
	})
}
