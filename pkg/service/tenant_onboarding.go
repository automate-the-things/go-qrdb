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
	"crypto"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// ActionTenantOnboard records OnboardTenant: a tenant created with its
// first admin.
const ActionTenantOnboard = audit.ActionTenantOnboard

// tenantOnboardingAuditComponent labels an onboarding record that could not
// be written, on qrdb_audit_write_failures_total{component=...}.
const tenantOnboardingAuditComponent = "tenant-onboarding"

// tenantOnboardingSettleTimeout bounds the write of an onboarding's outcome
// record, which is made after the tenant is committed or refused and so
// does not ride on the request's budget.
var tenantOnboardingSettleTimeout = 5 * time.Second

// TenantOnboardingServicer is the one service every transport's tenant-create
// verb delegates to. A tenant is created with its first admin's login
// credential, or not at all.
type TenantOnboardingServicer interface {
	// OnboardTenant creates a tenant and, as one unit, registers its trust
	// anchors, creates its first admin with the tenant's Admin role, and
	// binds the admin's certificate: signed from AdminCSRPEM by the tenant's
	// own Key B CA, or AdminCertPEM verified against the anchors. Every input
	// that can be refused is judged before anything is written, and a later
	// failure undoes what was created (bootstrap.ProvisionTenant, exclusive).
	// It returns the admin's certificate, never a key. The service bounds
	// the onboarding itself (DefaultTenantOnboardingTimeout); a caller's
	// sooner deadline still applies.
	OnboardTenant(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error)
}

// OnboardTenantRequest is a tenant to create with its first admin.
type OnboardTenantRequest struct {
	ID                string
	Name              string
	IsolationType     tenant.IsolationType
	BarrierAutoUnseal bool
	// VolumePool places an IsolationVolume/IsolationRaft tenant on this
	// pool (tenant.WithVolumePool). Empty uses the tenant's default pool.
	VolumePool string

	// AdminUsername is the first admin's account name. Required.
	AdminUsername string
	// AdminCSRPEM and AdminCertPEM name the admin's key: exactly one.
	AdminCSRPEM  []byte
	AdminCertPEM []byte
	// AdminChainPEM holds intermediates for AdminCertPEM. Optional.
	AdminChainPEM []byte
	// TrustAnchorsPEM registers the tenant's trust anchors. Required for
	// AdminCertPEM, optional otherwise.
	TrustAnchorsPEM []byte

	// SOUsername, one of SOCSRPEM and SOCertPEM, and SOPIN name the tenant's
	// optional security officer, enrolled with the so role alone: all of
	// them or none. Under strict separation of duties the SO differs from
	// the admin by name and by key; otherwise the admin may be named the
	// SO, by name and key together.
	SOUsername string
	SOCSRPEM   []byte
	SOCertPEM  []byte
	// SOChainPEM holds intermediates for SOCertPEM. Optional.
	SOChainPEM []byte
	SOPIN      []byte

	// PlacementPolicy is an optional signed placement policy at epoch 1, the
	// JSON of placementpolicy.Policy, signed by the first admin's key. It is
	// checked before anything is created and recorded before anything is
	// placed for the tenant.
	PlacementPolicy []byte

	// beforeActivate runs while the created tenant is still provisioning,
	// after its first admin is bound (bootstrap.TenantProvisionConfig's
	// BeforeActivate): a tenant import restores its databases there.
	beforeActivate func(ctx context.Context, info *tenant.TenantInfo) error
}

// so is the request's SO, or nil when it names none. The PIN is sealed into
// a *secure.Secret here, at the service boundary, and r.SOPIN is wiped;
// bootstrap.ProvisionTenant destroys the Secret.
func (r *OnboardTenantRequest) so(ctx context.Context) (*firstboot.SOConfig, error) {
	if r.SOUsername == "" && len(r.SOCSRPEM) == 0 && len(r.SOCertPEM) == 0 && len(r.SOChainPEM) == 0 && len(r.SOPIN) == 0 {
		return nil, nil
	}
	cfg := &firstboot.SOConfig{
		Username: r.SOUsername,
		CSRPEM:   r.SOCSRPEM,
		CertPEM:  r.SOCertPEM,
		ChainPEM: r.SOChainPEM,
	}
	// A missing PIN stays nil, for bootstrap to refuse as incomplete.
	if len(r.SOPIN) > 0 {
		pin, err := secure.NewSecret(ctx, r.SOPIN)
		if err != nil {
			return nil, &bootstrap.TenantSOEnrollmentError{Op: "PIN seal", Cause: err}
		}
		cfg.PIN = pin
	}
	return cfg, nil
}

// OnboardTenantResult is a created tenant and its first admin's credential.
type OnboardTenantResult struct {
	Tenant *tenant.TenantInfo
	Admin  TenantAdminCredential
	// SO is the tenant's security officer's credential, shaped like the
	// admin's; nil when the request named no SO.
	SO *TenantAdminCredential
}

// TenantAdminCredential is the first admin as onboarding left it.
type TenantAdminCredential struct {
	// UserID is the admin's account; zero when AwaitsBarrierInit.
	UserID   uint64
	Username string
	// CertPEM is the admin's certificate: signed from the CSR, or the
	// bring-your-own one as enrolled.
	CertPEM []byte
	// Serial is empty for a bring-your-own certificate.
	Serial     string
	Thumbprint string
	// AwaitsBarrierInit reports a tenant that keeps its identity records
	// behind its own barrier: the admin's account is created when the tenant
	// admin initializes that barrier, which only this certificate may do.
	AwaitsBarrierInit bool
}

// tenantOnboardingTenants is the slice of the tenant service onboarding needs.
type tenantOnboardingTenants interface {
	CreateTenant(ctx context.Context, id, name string, isolationType tenant.IsolationType, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error)
	tenant.CreateUndoer
}

// TenantOnboardingService is the production TenantOnboardingServicer.
type TenantOnboardingService struct {
	tenants     tenantOnboardingTenants
	users       user.UserServicer
	roles       role.RoleServicer
	certs       cert.CertProvider
	anchors     trustanchor.Registry
	pending     tenantadmin.Store
	trustDomain string
	logger      *slog.Logger
	homes       bootstrap.HomeEnsurer
	audit       audit.AuditLogger
	auditPolicy audit.FailurePolicy
	timeout     time.Duration
	barrierPins bootstrap.FirstAdminPinner
	pendingSign firstboot.CertSigner
	clientTrust ClientTrustRefresher
	pendingSOs  tenantadmin.Store
	// pendingAudit is TenantOnboardingDeps.PendingAudit.
	pendingAudit tenantadmin.AuditStore
	// tenantTrail is the sink a retry of the pending onboarding record
	// goes to; nil retries through audit.
	tenantTrail audit.AuditLogger
	// localTrail is TenantOnboardingDeps.LocalTrail.
	localTrail audit.AuditLogger
	soPINs     atomic.Pointer[firstboot.SOPINSetter]
	// strictSoD is TenantOnboardingDeps.SeparationOfDuties.
	strictSoD bool
	// policies is TenantOnboardingDeps.PlacementPolicies.
	policies PlacementPolicyCreator
}

// PlacementPolicyCreator checks the placement policy submitted with a
// tenant's create against the first admin's key before anything is created
// (placementpolicy.Service). claim records it, before the tenant's first
// placement decision; release takes the record back when the create is undone.
type PlacementPolicyCreator interface {
	CheckCreatePolicy(ctx context.Context, tenantID string, raw []byte, admin crypto.PublicKey) (claim, release func(context.Context) error, err error)
}

// DefaultTenantOnboardingTimeout bounds an onboarding from the service's
// side, whatever transport carried it, so a cluster that cannot commit still
// answers a caller that set no deadline of its own. It is sized for a
// sequence of consensus rounds, not one: the tenant record, its pool
// reservation and barrier, then the tenant's roles, its admin's account and
// the certificate binding. Expiry is not a cheap refusal: exclusive
// provisioning undoes what it wrote, and an undone create holds its id until
// every serving node has cleaned up after it (or, before the tenant-undo
// feature is active, retires it for good), so a budget sized for a single
// read turns a slow host into an id that cannot be re-created at once.
const DefaultTenantOnboardingTimeout = 60 * time.Second

// ClientTrustRefresher rebuilds the client-certificate trust this node's
// handshakes check, returning once the rebuilt trust is the one they read.
// clienttrust.Pool.Refresh is the implementation.
type ClientTrustRefresher interface {
	Refresh(ctx context.Context) error
}

// ClientTrustRefresherFunc adapts a function to ClientTrustRefresher.
type ClientTrustRefresherFunc func(ctx context.Context) error

// Refresh calls f.
func (f ClientTrustRefresherFunc) Refresh(ctx context.Context) error { return f(ctx) }

// Compile-time interface check.
var _ TenantOnboardingServicer = (*TenantOnboardingService)(nil)

// TenantOnboardingDeps are the collaborators of a TenantOnboardingService.
// Tenants, Users, Roles, Certs and Logger are required; Anchors is required
// for a tenant onboarded with trust anchors, and Pending for one whose
// identity records are behind its own barrier.
type TenantOnboardingDeps struct {
	Tenants     tenant.TenantServicer
	Users       user.UserServicer
	Roles       role.RoleServicer
	Certs       cert.CertProvider
	Anchors     trustanchor.Registry
	Pending     tenantadmin.Store
	TrustDomain string
	Logger      *slog.Logger
	// Homes provisions an isolated tenant's home store before its first record
	// is written (bootstrap.Dependencies.Homes). Nil leaves an isolated tenant's
	// onboarding to fail closed at its first record write.
	Homes bootstrap.HomeEnsurer
	// Audit is the compliance audit trail OnboardTenant records
	// tenant.onboard on. Nil disables emission.
	Audit audit.AuditLogger
	// AuditPolicy is the node's audit failure posture for OnboardTenant's
	// gating record. The zero value, audit.FailClosed, is the default.
	AuditPolicy audit.FailurePolicy
	// Timeout bounds each OnboardTenant. Zero or negative uses
	// DefaultTenantOnboardingTimeout.
	Timeout time.Duration
	// BarrierAnchors pins a pending first admin's thumbprint as the tenant
	// barrier's epoch-1 anchor (bootstrap.Dependencies.BarrierAnchors). Nil
	// pins nothing, which is right only for a node whose tenant service claims
	// no init statements.
	BarrierAnchors bootstrap.FirstAdminPinner

	// PendingAdminSigner signs the CSR of a first admin whose tenant keeps
	// its identity records -- and its Key B CA -- behind its own barrier
	// (bootstrap.Dependencies.PendingAdminSigner): the node's cluster CA
	// through ceremony.AdminCSRSigner, or a composer's own signer. Nil is a
	// node with no cluster CA key: a system-managed barrier serves from
	// creation, so the tenant's Key B CA signs; a self-managed one is sealed
	// until its admin initializes it, so such a CSR is refused with
	// *ceremony.AdminCredentialRequiresCAError before the tenant is created,
	// and the admin brings their own certificate instead.
	PendingAdminSigner firstboot.CertSigner

	// ClientTrust rebuilds this node's client-certificate trust after a
	// create commits and before it answers, so the admin certificate the
	// answer carries -- signed by the tenant's new login CA -- is admitted
	// on this node's next handshake. Nil skips the rebuild, which is right
	// only for a node whose handshakes do not check client certificates.
	ClientTrust ClientTrustRefresher

	// PendingSOs records a tenant SO pending behind its tenant's own
	// barrier (bootstrap.Dependencies.PendingSOs), beside Pending.
	PendingSOs tenantadmin.Store

	// PendingAudit holds the onboarding record bound for the tenant's own
	// audit trail until that trail takes it (EmitPendingOnboardAudit): a
	// self-managed tenant's trail is behind its sealed barrier when the
	// onboarding answers. Nil emits the record once, best effort.
	PendingAudit tenantadmin.AuditStore

	// TenantTrail is the tenant's own trail alone, the sink a retry of the
	// pending onboarding record goes to (EmitPendingOnboardAudit). The
	// first attempt goes to Audit, which on a node is the node-local trail
	// and the tenant's trail together: a retry through Audit would write
	// the record to the node-local trail again each time the tenant's trail
	// refuses it. Nil retries through Audit.
	TenantTrail audit.AuditLogger

	// LocalTrail is the node-local trail alone, the half of Audit that is
	// not TenantTrail; with both set the first attempt writes the record to
	// LocalTrail once, best effort, and files the pending record on
	// TenantTrail alone; nil sends the first attempt through Audit.
	LocalTrail audit.AuditLogger

	// SOPINs commits a tenant SO's PIN (bootstrap.Dependencies.SOPINs). A
	// node whose SO authenticator is built after this service attaches it
	// with AttachSOPINs. Nil refuses a request that names an SO.
	SOPINs firstboot.SOPINSetter

	// SeparationOfDuties is the strict separation-of-duties posture, as
	// wiring.ResolveStrictSeparation resolves it: under it the tenant SO
	// must differ from the first admin by username and by key, outside it
	// the SO may be the admin (bootstrap.Dependencies.SeparationOfDuties).
	SeparationOfDuties bool

	// PlacementPolicies checks and records a placement policy submitted with
	// a create. Nil refuses a request that carries one.
	PlacementPolicies PlacementPolicyCreator
}

// NewTenantOnboardingService returns the production TenantOnboardingServicer.
func NewTenantOnboardingService(deps TenantOnboardingDeps) *TenantOnboardingService {
	timeout := deps.Timeout
	if timeout <= 0 {
		timeout = DefaultTenantOnboardingTimeout
	}
	s := &TenantOnboardingService{
		timeout:     timeout,
		tenants:     deps.Tenants,
		users:       deps.Users,
		roles:       deps.Roles,
		certs:       deps.Certs,
		anchors:     deps.Anchors,
		pending:     deps.Pending,
		trustDomain: deps.TrustDomain,
		logger:      deps.Logger,
		homes:       deps.Homes,
		audit:       deps.Audit,
		auditPolicy: deps.AuditPolicy,
		barrierPins: deps.BarrierAnchors,
		pendingSign: deps.PendingAdminSigner,
		clientTrust: deps.ClientTrust,
		pendingSOs:  deps.PendingSOs,
		strictSoD:   deps.SeparationOfDuties,
		policies:    deps.PlacementPolicies,

		pendingAudit: deps.PendingAudit,
		tenantTrail:  deps.TenantTrail,
		localTrail:   deps.LocalTrail,
	}
	if deps.SOPINs != nil {
		s.AttachSOPINs(deps.SOPINs)
	}
	return s
}

// AttachSOPINs sets the seam a tenant SO's PIN is committed through, for a
// node whose SO authenticator is built after this service.
func (s *TenantOnboardingService) AttachSOPINs(pins firstboot.SOPINSetter) {
	s.soPINs.Store(&pins)
}

// SOPINs is the attached SO PIN seam, or nil. First boot commits the system
// SO's PIN through the same seam.
func (s *TenantOnboardingService) SOPINs() firstboot.SOPINSetter {
	if p := s.soPINs.Load(); p != nil {
		return *p
	}
	return nil
}

// onboardEvent renders a tenant-onboarding event naming req.ID -- the
// AFFECTED tenant being created -- as its resource. Onboarding is a platform
// event: it goes to the system tenant's trail, see statusChangeEvent. The
// platform trail holds no tenant username, so the admin's username is not on
// it: onboardTenantEvent records it on the tenant's own trail.
func onboardEvent(ctx context.Context, req *OnboardTenantRequest) audit.AuditEvent {
	return audit.AuditEvent{
		Actor:    platformActor(ctx),
		TenantID: tenantid.System,
		Resource: tenantResource(req.ID),
		Action:   ActionTenantOnboard,
		Attributes: map[string]any{
			"isolation_type": string(req.IsolationType),
		},
	}
}

// onboardTenantEvent renders the tenant's own record of its onboarding,
// naming its admin account, filed on the new tenant's trail once the tenant
// exists.
func onboardTenantEvent(ctx context.Context, req *OnboardTenantRequest) audit.AuditEvent {
	return audit.AuditEvent{
		Actor:    platformActor(ctx),
		TenantID: tenantid.Normalize(req.ID),
		Resource: tenantResource(req.ID),
		Action:   ActionTenantOnboard,
		Outcome:  audit.OutcomeSuccess,
		Attributes: map[string]any{
			"admin_username": req.AdminUsername,
			"isolation_type": string(req.IsolationType),
		},
	}
}

// OnboardTenant implements TenantOnboardingServicer.
func (s *TenantOnboardingService) OnboardTenant(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
	if s.tenants == nil || s.users == nil || s.roles == nil || s.certs == nil || s.logger == nil {
		return nil, &TenantOnboardingNotConfiguredError{}
	}
	if req == nil || req.ID == "" {
		return nil, &TenantOnboardingFieldError{Field: "id"}
	}
	if req.AdminUsername == "" {
		return nil, &TenantOnboardingFieldError{Field: "admin_username"}
	}
	// The tenant ID is its principals' SPIFFE trust domain: refuse one no
	// certificate could ever name before anything is written.
	if err := tenant.ValidateTenantIDTrustDomain(req.ID, s.trustDomain); err != nil {
		return nil, err
	}
	isolation := req.IsolationType
	if isolation == "" {
		// Unspecified isolation is a prefix tenant, as tenant creation has
		// always read it (TenantInfo.EffectiveIsolationType).
		isolation = tenant.IsolationPrefix
	}
	// The service bounds the whole onboarding, the policy check's reads
	// included; the caller's sooner deadline still applies. The audit outcome
	// is settled on its own bound, so an onboarding the deadline cut short is
	// still recorded.
	provisionCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// A submitted placement policy is checked before anything is written: an
	// invalid one creates nothing.
	homes, err := s.checkPlacementPolicy(provisionCtx, req)
	if err != nil {
		return nil, err
	}
	opts := []tenant.CreateTenantOption{tenant.WithBarrierAutoUnseal(req.BarrierAutoUnseal)}
	if req.VolumePool != "" {
		opts = append(opts, tenant.WithVolumePool(req.VolumePool))
	}

	ev := onboardEvent(ctx, req)
	if s.audit != nil {
		ev.Outcome = audit.OutcomePermitted
		if err := audit.EmitGated(ctx, s.audit, tenantOnboardingAuditComponent, s.auditPolicy, ev); err != nil {
			return nil, err
		}
	}
	// The outcome is recorded after the tenant is committed or refused, so
	// it does not ride on the request's budget, which the provisioning may
	// have spent: it writes on its own bound.
	settle := func(err error) {
		if s.audit == nil {
			return
		}
		if err == nil {
			ev.Outcome = audit.OutcomeSuccess
		} else {
			ev.Outcome = audit.OutcomeFailure + ":onboard-failed"
		}
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tenantOnboardingSettleTimeout)
		defer cancel()
		audit.EmitBestEffort(actx, s.audit, tenantOnboardingAuditComponent, ev)
		if err == nil {
			// The tenant's record is filed on a bound of its own: a platform
			// sink that spends the outcome's bound must not leave the
			// tenant's trail without the record or a pending copy to retry.
			tctx, tcancel := context.WithTimeout(context.WithoutCancel(ctx), tenantOnboardingSettleTimeout)
			defer tcancel()
			s.fileTenantOnboardEvent(tctx, req.ID, onboardTenantEvent(ctx, req))
		}
	}

	keyB := &bootstrap.KeyBSigner{Certs: s.certs}
	// With no cluster CA, a pending admin's CSR can be signed only by a Key B
	// that is readable at create: one behind a system-managed barrier.
	pendingSign := s.pendingSign
	if pendingSign == nil && req.BarrierAutoUnseal {
		pendingSign = keyB
	}
	deps := bootstrap.Dependencies{
		Tenants:            s.tenants,
		Users:              s.users,
		Roles:              s.roles,
		Signer:             keyB,
		PendingAdminSigner: pendingSign,
		TrustAnchors:       s.anchors,
		PendingAdmins:      s.pending,
		BarrierAnchors:     s.barrierPins,
		TrustDomain:        s.trustDomain,
		Homes:              homes,
		PendingSOs:         s.pendingSOs,
		SOPINs:             s.SOPINs(),
		SeparationOfDuties: s.strictSoD,
		Logger:             s.logger,
		HostClosed:         raftHostClosed,
	}
	soCfg, err := req.so(provisionCtx)
	if err != nil {
		settle(err)
		return nil, err
	}
	result, err := bootstrap.ProvisionTenant(provisionCtx, bootstrap.TenantProvisionConfig{
		TenantID:        req.ID,
		DisplayName:     req.Name,
		Isolation:       isolation,
		AdminUsername:   req.AdminUsername,
		AdminCSRPEM:     req.AdminCSRPEM,
		AdminCertPEM:    req.AdminCertPEM,
		AdminChainPEM:   req.AdminChainPEM,
		TrustAnchorsPEM: req.TrustAnchorsPEM,
		CreateOptions:   opts,
		AdminEnrollment: bootstrap.AdminEnrollCert,
		Exclusive:       true,
		SO:              soCfg,
		BeforeActivate:  req.beforeActivate,
	}, deps)
	if err != nil {
		settle(err)
		return nil, err
	}
	if result.AdminCompletionDue {
		// The admin's account is a chain of raft writes after the commit:
		// it completes alongside the answer, retried on its own bound, never
		// on the request's. A completion that runs out of its bound is
		// finished by the tenant's next barrier unseal or status read.
		go s.completeAdmin(context.WithoutCancel(ctx), req.ID, deps)
	}
	s.refreshClientTrust(ctx, req.ID)
	settle(nil)
	// The record the create committed is the answer: reading it back would
	// spend the request's budget on one more read and, failing, report a
	// committed tenant as not created.
	var so *TenantAdminCredential
	if result.SOUsername != "" {
		so = &TenantAdminCredential{
			UserID:            result.SOUserID,
			Username:          result.SOUsername,
			CertPEM:           result.SOCertPEM,
			Serial:            result.SOCertSerial,
			Thumbprint:        result.SOCertThumbprint,
			AwaitsBarrierInit: result.SOAwaitsBarrierInit,
		}
	}
	return &OnboardTenantResult{
		SO:     so,
		Tenant: result.Tenant,
		Admin: TenantAdminCredential{
			UserID:            result.AdminUserID,
			Username:          result.AdminUsername,
			CertPEM:           result.AdminCertPEM,
			Serial:            result.AdminCertSerial,
			Thumbprint:        result.AdminCertThumbprint,
			AwaitsBarrierInit: result.AdminAwaitsBarrierInit,
		},
	}, nil
}

// checkPlacementPolicy checks req's placement policy, if it carries one,
// against its first admin's key, and returns the homes its tenant is
// provisioned with: the service's own, behind the policy's claim.
func (s *TenantOnboardingService) checkPlacementPolicy(ctx context.Context, req *OnboardTenantRequest) (bootstrap.HomeEnsurer, error) {
	if len(req.PlacementPolicy) == 0 {
		return s.homes, nil
	}
	if s.policies == nil {
		return nil, &TenantOnboardingFieldError{Field: "placement_policy"}
	}
	admin, err := adminPublicKey(req)
	if err != nil {
		return nil, err
	}
	claim, release, err := s.policies.CheckCreatePolicy(ctx, req.ID, req.PlacementPolicy, admin)
	if err != nil {
		return nil, err
	}
	return policyHomes{homes: s.homes, claim: claim, release: release}, nil
}

// policyHomes records a new tenant's placement policy before its home, the
// first thing placed for it, so no placement decision runs without the
// policy.
type policyHomes struct {
	// homes is the service's HomeEnsurer; nil where a tenant has no home.
	homes          bootstrap.HomeEnsurer
	claim, release func(context.Context) error
}

// EnsureHome implements bootstrap.HomeEnsurer.
func (h policyHomes) EnsureHome(ctx context.Context, tenantID string) error {
	if err := h.claim(ctx); err != nil {
		return &TenantPlacementPolicyError{TenantID: tenantID, Err: err}
	}
	if h.homes == nil {
		return nil
	}
	return h.homes.EnsureHome(ctx, tenantID)
}

// UndoHome takes the policy back when the tenant's create is undone.
func (h policyHomes) UndoHome(ctx context.Context, _ string) error {
	return h.release(ctx)
}

// adminPublicKey is the first admin's public key, from its CSR or its
// certificate's leaf.
func adminPublicKey(req *OnboardTenantRequest) (crypto.PublicKey, error) {
	if len(req.AdminCSRPEM) > 0 {
		block, _ := pem.Decode(req.AdminCSRPEM)
		if block == nil {
			return nil, &TenantOnboardingFieldError{Field: "admin_csr_pem"}
		}
		csr, err := x509.ParseCertificateRequest(block.Bytes)
		if err != nil {
			return nil, &TenantOnboardingFieldError{Field: "admin_csr_pem"}
		}
		return csr.PublicKey, nil
	}
	block, _ := pem.Decode(req.AdminCertPEM)
	if block == nil {
		return nil, &TenantOnboardingFieldError{Field: "admin_cert_pem"}
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, &TenantOnboardingFieldError{Field: "admin_cert_pem"}
	}
	return leaf.PublicKey, nil
}

// TenantPlacementPolicyError is a tenant's create undone because the
// placement policy it carried could not be recorded: nothing is placed for a
// tenant ahead of its policy.
type TenantPlacementPolicyError struct {
	TenantID string
	Err      error
}

func (e *TenantPlacementPolicyError) Error() string {
	return "tenant " + e.TenantID + " not created: its placement policy was not recorded: " + e.Err.Error()
}

func (e *TenantPlacementPolicyError) Unwrap() error { return e.Err }

// refreshClientTrust rebuilds this node's client-certificate trust so the
// handshake that follows the answer admits the admin certificate it carries.
// The tenant is committed whatever this returns, so a failed rebuild is
// logged, not reported: the node's periodic rebuild admits the certificate
// within its interval.
func (s *TenantOnboardingService) refreshClientTrust(ctx context.Context, tenantID string) {
	if s.clientTrust == nil {
		return
	}
	if err := s.clientTrust.Refresh(ctx); err != nil {
		s.logger.Warn("tenant onboarding: client trust not rebuilt before answering; the periodic rebuild will admit the admin certificate",
			"tenant", tenantID, "error", err)
	}
}

// raftHostClosed reports whether err came from a closed Raft host, which
// never reopens. It is the go-quicraft check bootstrap is handed rather than
// importing go-quicraft itself.
func raftHostClosed(err error) bool {
	return errors.Is(err, quicraft.ErrClosed)
}

// completeAdmin creates the account of a tenant admin whose barrier was
// serving when the tenant was committed (bootstrap's AdminCompletionDue),
// retried within bootstrap's default bounds, and logs how it ended. It stops
// at once when the Raft host closes under it: the node is stopping, and the
// record left pending completes at the tenant's next barrier unseal.
func (s *TenantOnboardingService) completeAdmin(ctx context.Context, tenantID string, deps bootstrap.Dependencies) {
	done, err := bootstrap.CompletePendingTenantAdminWithin(ctx, tenantID, deps, bootstrap.AdminCompletionBounds{})
	switch {
	case err == nil && done:
		s.logger.Info("tenant admin account created after its tenant's create answered",
			slog.String("tenant", tenantID))
	case err == nil:
	default:
		s.logger.Error("tenant admin completion stopped; the tenant's next barrier unseal or status read completes it",
			slog.String("tenant", tenantID), slog.Any("error", err))
	}
}

// fileTenantOnboardEvent files the onboarding record bound for the tenant's
// own audit trail. With a pending store the record is kept there first,
// stamped with the onboarding's time, then appended at once if the trail
// takes it; the trail of a tenant whose barrier is still sealed takes it when
// the barrier is up (EmitPendingOnboardAudit). Without a pending store, or
// when the record cannot be kept, it is emitted once, best effort.
func (s *TenantOnboardingService) fileTenantOnboardEvent(ctx context.Context, tenantID string, ev audit.AuditEvent) {
	if s.pendingAudit == nil {
		audit.EmitBestEffort(ctx, s.audit, tenantOnboardingAuditComponent, ev)
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	// The record's identity is its request id and time: a retry that finds
	// an event with both already in the trail appends nothing.
	if ev.RequestID == "" {
		ev.RequestID = onboardEventID()
	}
	record, err := json.Marshal(ev)
	if err == nil {
		err = s.pendingAudit.Create(ctx, tenantID, record)
	}
	if err != nil {
		s.logger.Error("tenant onboarding audit record not kept for the tenant's trail; emitting it once",
			slog.String("tenant", tenantID), slog.Any("error", err))
		audit.EmitBestEffort(ctx, s.audit, tenantOnboardingAuditComponent, ev)
		return
	}
	sink := s.audit
	if s.localTrail != nil && s.tenantTrail != nil {
		audit.EmitBestEffort(ctx, s.localTrail, tenantOnboardingAuditComponent, ev)
		sink = s.tenantTrail
	}
	if err := s.emitPendingOnboardAudit(ctx, tenantID, sink); err != nil {
		s.logger.Debug("tenant onboarding audit record waits for the tenant's trail",
			slog.String("tenant", tenantID), slog.Any("error", err))
	}
}

// EmitPendingOnboardAudit appends tenantID's pending onboarding record
// (TenantOnboardingDeps.PendingAudit) to the tenant's own audit trail, then
// deletes it. The record is deleted only after the append succeeded, so a
// refused append -- the trail of a tenant whose barrier is still sealed --
// keeps it for the next call: the tenant's barrier init, unseal or status
// read. A tenant with no pending record is a no-op, so a later unseal appends
// nothing. Callers run it on one node per tenant, the leader of the tenant's
// home group, so the record is appended once.
func (s *TenantOnboardingService) EmitPendingOnboardAudit(ctx context.Context, tenantID string) error {
	sink := s.tenantTrail
	if sink == nil {
		sink = s.audit
	}
	return s.emitPendingOnboardAudit(ctx, tenantID, sink)
}

// emitPendingOnboardAudit emits tenantID's pending onboarding record on sink
// and deletes it once sink has taken it. The first attempt's sink is the
// tenant's trail alone when the node-local trail is given separately
// (TenantOnboardingDeps.LocalTrail), else the node's whole audit sink; a
// retry's is the tenant's trail alone, because the node-local trail was
// offered the record at the first attempt.
func (s *TenantOnboardingService) emitPendingOnboardAudit(ctx context.Context, tenantID string, sink audit.AuditLogger) error {
	if s.pendingAudit == nil || sink == nil {
		return nil
	}
	// Concurrent barrier-ready callbacks for one tenant reach here, on this
	// node and on others. The emitter first claims the record in the
	// replicated store, swapping it for a lease-stamped claim atomically, so
	// only one emitter at a time appends it: a second one finds the claim and
	// leaves the record to its holder. A failed emit releases the claim,
	// leaving the record pending for a retry; a holder that stops leaves a
	// claim whose lease runs out, and the next emitter takes it over.
	record, err := s.pendingAudit.Get(ctx, tenantID)
	if err != nil || record == nil {
		return err
	}
	ev, raw, claim, err := decodePendingAudit(record)
	if err != nil {
		return err
	}
	now := time.Now()
	if claim != nil && now.Before(claim.ClaimedUntil) {
		return nil
	}
	// An earlier append whose outcome was unknown may have committed, or may
	// still apply. Until the trail appends a retried onboarding event once,
	// re-sending it could chain it twice, so the record waits, kept, for the
	// feature. Once it is active the retry carries the append-once marker,
	// and apply keeps one event for a marked proposal and its marked retry.
	// An unmarked proposal that applies after its marked retry finds the
	// retry's once-record and appends nothing, the same on every replica
	// (audit.Chain.Append); one that applies before the retry is proposed
	// leaves no once-record, so that retry still appends a second event.
	// No elapsed time is taken as proof that the
	// earlier proposal was lost. A claim whose holder stopped mid-append is
	// such an append too.
	uncertain := claim != nil && claim.Uncertain
	if reporter, reports := sink.(appendOnceReporter); uncertain && reports {
		enabled, gateErr := reporter.AppendOnceEnabled(ctx, tenantID)
		if gateErr != nil || !enabled {
			return gateErr
		}
	}
	until := now.Add(pendingAuditClaimLease)
	// The claim records the append it is about to make as uncertain, so an
	// emitter taking over the claim of a holder that stopped mid-append
	// retries it only under the append-once marker.
	claimed, err := json.Marshal(pendingAuditClaim{
		ClaimedBy: onboardEventID(), ClaimedUntil: until, Event: raw, Uncertain: true,
	})
	if err != nil {
		return &tenantadmin.StoreError{Op: "encode", Err: err}
	}
	won, err := s.pendingAudit.Replace(ctx, tenantID, record, claimed)
	if err != nil || !won {
		return err
	}
	// The append runs within the lease, so it ends before another emitter
	// may take the claim over.
	emitCtx, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	// An earlier attempt may have appended the record and then failed to
	// delete it, or stopped between the two: the trail already holding the
	// event is the append, so only the pending record is removed.
	appended, err := trailHolds(emitCtx, sink, ev)
	if err == nil && !appended {
		err = sink.Emit(emitCtx, ev)
	}
	if err != nil {
		// Release the claim so a retry need not wait out the lease; should
		// the release fail, the lease running out releases it. An append
		// whose outcome is unknown -- or a retry of one -- is released as an
		// expired claim marked uncertain, so the retry waits for the trail
		// to append it once.
		release := raw
		if uncertain || onboardAppendUncertain(err) {
			if marked, markErr := json.Marshal(pendingAuditClaim{
				ClaimedBy: onboardEventID(), Event: raw, Uncertain: true,
			}); markErr == nil {
				release = marked
			}
		}
		_, _ = s.pendingAudit.Replace(context.WithoutCancel(ctx), tenantID, claimed, release)
		return err
	}
	_, err = s.pendingAudit.Delete(ctx, tenantID, claimed)
	return err
}

// pendingAuditClaimLease bounds how long an emitter holds a pending
// onboarding record it claimed before another emitter may take it over.
const pendingAuditClaimLease = 2 * time.Minute

// pendingAuditClaim is a pending onboarding record claimed by an emitter:
// the record as it was kept (Event), the claim's random identity and when
// its lease runs out.
type pendingAuditClaim struct {
	ClaimedBy    string          `json:"claimed_by"`
	ClaimedUntil time.Time       `json:"claimed_until"`
	Event        json.RawMessage `json:"event"`
	// Uncertain records an append whose outcome was unknown (it may have
	// committed). Until the trail appends the event once per identity
	// (appendOnceReporter), the record is not re-sent: a second append
	// would chain it twice.
	Uncertain bool `json:"uncertain,omitempty"`
}

// appendOnceReporter is a trail that reports whether it appends a retried
// onboarding event once (ReplicatedLogger.AppendOnceEnabled). A trail
// without it gates nothing, as a single-binary composition, so a retry of an
// uncertain append goes ahead.
type appendOnceReporter interface {
	AppendOnceEnabled(ctx context.Context, tenantID string) (bool, error)
}

// decodePendingAudit decodes a pending onboarding record, either as kept or
// claimed by an emitter, into its event, the event as kept, and the claim
// (nil for an unclaimed record).
func decodePendingAudit(record []byte) (audit.AuditEvent, []byte, *pendingAuditClaim, error) {
	var ev audit.AuditEvent
	var claim pendingAuditClaim
	if err := json.Unmarshal(record, &claim); err == nil && claim.ClaimedBy != "" && len(claim.Event) > 0 {
		if err := json.Unmarshal(claim.Event, &ev); err != nil {
			return ev, nil, nil, &tenantadmin.StoreError{Op: "decode", Err: err}
		}
		return ev, claim.Event, &claim, nil
	}
	if err := json.Unmarshal(record, &ev); err != nil {
		return ev, nil, nil, &tenantadmin.StoreError{Op: "decode", Err: err}
	}
	return ev, record, nil, nil
}

// onboardAppendUncertain reports whether an onboarding append that failed
// with err may still have committed: its proposal ran out of time or was
// cancelled, or the write says outright that its outcome is unknown.
func onboardAppendUncertain(err error) bool {
	return errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// onboardEventID is a random identity for an onboarding audit record.
func onboardEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails (Go 1.24+)
	return "tenant-onboard-" + hex.EncodeToString(b[:])
}

// trailHolds reports whether sink already holds ev: an event of ev's tenant
// and action with ev's request id and time. A record with no request id (one
// kept before records carried one) is never found, so it is appended.
func trailHolds(ctx context.Context, sink audit.AuditLogger, ev audit.AuditEvent) (bool, error) {
	if ev.RequestID == "" {
		return false, nil
	}
	filter := audit.Filter{
		TenantID: ev.TenantID,
		Action:   ev.Action,
		From:     ev.Timestamp,
		To:       ev.Timestamp.Add(time.Nanosecond),
		Limit:    1000,
	}
	for {
		page, err := sink.Query(ctx, filter)
		if err != nil {
			return false, err
		}
		if page == nil {
			return false, nil
		}
		for _, got := range page.Events {
			if got.RequestID == ev.RequestID && got.Timestamp.Equal(ev.Timestamp) {
				return true, nil
			}
		}
		if page.Next == "" {
			return false, nil
		}
		filter.Cursor = page.Next
	}
}
