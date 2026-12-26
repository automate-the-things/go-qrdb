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
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// ---------------------------------------------------------------------------
// test infrastructure
//
// TenantOnboardingService is a thin orchestrator over bootstrap.ProvisionTenant;
// these tests exercise it over the SAME production collaborators the rest of
// this package already builds test doubles for (newCertEnrollmentProvider,
// newCertEnrollmentUserStore in cert_enrollment_test.go) plus a fresh
// tenant.TenantServicer and role.RoleServicer, so what is proven is the real
// seam wiring (validation, isolation defaulting, audit gating/settling,
// result mapping) rather than a mock standing in for it.
// ---------------------------------------------------------------------------

// newOnboardingTenantService returns a real, no-seal tenant.TenantServicer
// over a fresh in-memory store. It is sufficient for prefix-isolated tenants,
// which every test here creates.
func newOnboardingTenantService(t *testing.T) tenant.TenantServicer {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("tenant.NewKVTenantService: %v", err)
	}
	return svc
}

// newOnboardingRoleStore returns a real role.RoleServicer over a fresh
// in-memory store.
func newOnboardingRoleStore(t *testing.T) role.RoleServicer {
	t.Helper()
	svc, err := role.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}
	return svc
}

// newOnboardingDeps returns a fully configured TenantOnboardingDeps: every
// required collaborator present, no audit sink. Individual tests override
// the fields they need to exercise. The no-seal tenant service seals nothing,
// so a pending admin's CSR can be signed by the same CA as any other here.
func newOnboardingDeps(t *testing.T) TenantOnboardingDeps {
	t.Helper()
	certs := newCertEnrollmentProvider(t)
	return TenantOnboardingDeps{
		Tenants:            newOnboardingTenantService(t),
		Users:              newCertEnrollmentUserStore(t),
		Roles:              newOnboardingRoleStore(t),
		Certs:              certs,
		Anchors:            trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore()),
		TrustDomain:        enrollmentTrustDomain,
		Logger:             slog.New(slog.DiscardHandler),
		PendingAdminSigner: &bootstrap.KeyBSigner{Certs: certs},
	}
}

// onboardingFailingGetTenant wraps a real tenant.TenantServicer, delegating
// every method except GetTenant, which it faithfully fails -- modeling a
// tenant read that times out after bootstrap.ProvisionTenant has committed
// the tenant, as a linearizable read does on a loaded cluster.
type onboardingFailingGetTenant struct {
	tenant.TenantServicer
	err error
}

func (f *onboardingFailingGetTenant) GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	return nil, f.err
}

// errOnboardingReadBack is what committedOnlyTenants answers every GetTenant
// with.
var errOnboardingReadBack = errors.New("tenant read back after its create")

// committedOnlyTenants wraps a real tenant.TenantServicer and fails every
// GetTenant: a create answers with the record its CreateTenant committed and
// never reads the tenant back. With autoUnseal set, CreateTenant answers as
// the real service does for a system-managed barrier tenant, whose barrier
// is serving by the time the record is committed; the double does not
// register a barrier, so DeleteTenant has no record to remove.
type committedOnlyTenants struct {
	tenant.TenantServicer
	autoUnseal bool
}

func (c *committedOnlyTenants) CreateTenant(ctx context.Context, id, name string, isolationType tenant.IsolationType, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	if !c.autoUnseal {
		return c.TenantServicer.CreateTenant(ctx, id, name, isolationType, opts...)
	}
	now := time.Now().UTC()
	info := &tenant.TenantInfo{ID: id, Name: name, IsolationType: isolationType, BarrierAutoUnseal: true, CreatedAt: now, UpdatedAt: now}
	// The double runs the first-admin binder as CreateTenant does; it has no
	// record to undo.
	return tenanttest.Bind(ctx, info, nil, opts...)
}

func (c *committedOnlyTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, errOnboardingReadBack
}

// stallingAdminUsers is a user store whose CreateUser stalls until released,
// as a raft proposal does while its shard's leader settles: the slow proposer
// an auto-unseal tenant's admin account waits on. It closes entered when the
// first CreateUser starts.
type stallingAdminUsers struct {
	user.UserServicer
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *stallingAdminUsers) CreateUser(ctx context.Context, req *user.CreateUserRequest) (*user.User, error) {
	s.once.Do(func() { close(s.entered) })
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.UserServicer.CreateUser(ctx, req)
}

// signallingPendingAdmins closes deleted once a pending admin record has
// been deleted, which is the last step of completing the admin's account.
type signallingPendingAdmins struct {
	tenantadmin.Store
	deleted chan struct{}
	once    sync.Once
}

func (s *signallingPendingAdmins) Delete(ctx context.Context, tenantID string, read *tenantadmin.Pending) (bool, error) {
	deleted, err := s.Store.Delete(ctx, tenantID, read)
	if err != nil {
		return false, err
	}
	s.once.Do(func() { close(s.deleted) })
	return deleted, nil
}

// ---------------------------------------------------------------------------
// Not configured / field validation
// ---------------------------------------------------------------------------

func TestOnboardTenant_NotConfiguredWithoutDependencies(t *testing.T) {
	svc := NewTenantOnboardingService(TenantOnboardingDeps{})
	var notConfigured *TenantOnboardingNotConfiguredError
	_, err := svc.OnboardTenant(context.Background(), &OnboardTenantRequest{ID: "acme", AdminUsername: "admin"})
	if !errors.As(err, &notConfigured) {
		t.Fatalf("OnboardTenant without dependencies = %v, want *TenantOnboardingNotConfiguredError", err)
	}
}

func TestOnboardTenant_FieldValidation(t *testing.T) {
	svc := NewTenantOnboardingService(newOnboardingDeps(t))
	ctx := context.Background()

	tests := []struct {
		name string
		req  *OnboardTenantRequest
		want string
	}{
		{"nil request", nil, "id"},
		{"empty id", &OnboardTenantRequest{AdminUsername: "admin"}, "id"},
		{"empty admin username", &OnboardTenantRequest{ID: "acme"}, "admin_username"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var field *TenantOnboardingFieldError
			_, err := svc.OnboardTenant(ctx, tt.req)
			if !errors.As(err, &field) || field.Field != tt.want {
				t.Fatalf("OnboardTenant(%+v) = %v, want *TenantOnboardingFieldError{%s}", tt.req, err, tt.want)
			}
		})
	}
}

// A tenant ID is the trust domain of every SPIFFE ID minted into it, so
// onboarding refuses one that cannot be a trust domain, and the cluster's own
// trust domain, before anything is provisioned.
func TestOnboardTenant_RefusesAnIDThatCannotBeATrustDomain(t *testing.T) {
	deps := newOnboardingDeps(t)
	svc := NewTenantOnboardingService(deps)
	ctx := context.Background()

	tests := []struct {
		name string
		id   string
		want error
	}{
		{"uppercase", "Acme", spiffe.ErrTrustDomainInvalid},
		{"cluster trust domain", enrollmentTrustDomain, tenant.ErrTenantIDIsClusterTrustDomain},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{ID: tt.id, AdminUsername: "admin"})
			var tdErr *tenant.TenantTrustDomainError
			if !errors.As(err, &tdErr) || tdErr.TenantID != tt.id || !errors.Is(err, tt.want) {
				t.Fatalf("OnboardTenant(%q) = %v, want *tenant.TenantTrustDomainError wrapping %v", tt.id, err, tt.want)
			}
			if _, getErr := deps.Tenants.GetTenant(ctx, tt.id); getErr == nil {
				t.Fatalf("tenant %q was created despite the refusal", tt.id)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// CSR-mode success
// ---------------------------------------------------------------------------

// TestOnboardTenant_CSRSuccess_CreatesTenantAndAdmin covers the common path:
// an admin CSR, no isolation specified (defaults to prefix), no volume pool.
func TestOnboardTenant_CSRSuccess_CreatesTenantAndAdmin(t *testing.T) {
	ctx := context.Background()
	svc := NewTenantOnboardingService(newOnboardingDeps(t))

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID:            "acme",
		Name:          "Acme Corp",
		AdminUsername: "admin",
		AdminCSRPEM:   csrPEM,
	})
	if err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	if result.Tenant == nil || result.Tenant.ID != "acme" || result.Tenant.IsolationType != tenant.IsolationPrefix {
		t.Fatalf("Tenant = %+v, want acme/prefix", result.Tenant)
	}
	if result.Admin.Username != "admin" || result.Admin.UserID == 0 {
		t.Fatalf("Admin = %+v, want admin with a non-zero UserID", result.Admin)
	}
	if len(result.Admin.CertPEM) == 0 || result.Admin.Serial == "" || result.Admin.Thumbprint == "" {
		t.Fatalf("Admin credential missing cert material: %+v", result.Admin)
	}
	if result.Admin.AwaitsBarrierInit {
		t.Fatal("AwaitsBarrierInit = true for a prefix-isolated tenant, want false")
	}
}

// TestOnboardTenant_VolumePoolOptionPlumbedThrough exercises the
// req.VolumePool != "" branch: the no-seal tenant service used by these
// tests ignores CreateTenantOptions outright, so the request still
// succeeds, but the option is constructed and passed down rather than
// skipped.
func TestOnboardTenant_VolumePoolOptionPlumbedThrough(t *testing.T) {
	ctx := context.Background()
	svc := NewTenantOnboardingService(newOnboardingDeps(t))

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID:            "acme",
		AdminUsername: "admin",
		AdminCSRPEM:   csrPEM,
		VolumePool:    "pool-1",
	})
	if err != nil {
		t.Fatalf("OnboardTenant with VolumePool set: %v", err)
	}
	if result.Tenant.ID != "acme" {
		t.Fatalf("Tenant.ID = %q, want acme", result.Tenant.ID)
	}
}

// ---------------------------------------------------------------------------
// BYOC-mode success
// ---------------------------------------------------------------------------

// TestOnboardTenant_BYOCSuccess_NoSerialIssued covers the bring-your-own-cert
// path: the admin supplies its own certificate, chaining to the trust
// anchors registered alongside the tenant. Unlike the CSR path, this
// cluster never issued the certificate, so no serial is recorded.
func TestOnboardTenant_BYOCSuccess_NoSerialIssued(t *testing.T) {
	ctx := context.Background()
	svc := NewTenantOnboardingService(newOnboardingDeps(t))

	root := newTestRoot(t, "acme-root")
	leaf := root.clientLeaf(t, "admin", "acme")

	result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID:              "acme",
		AdminUsername:   "admin",
		AdminCertPEM:    pemOf(leaf),
		TrustAnchorsPEM: pemOf(root.cert),
	})
	if err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	if result.Admin.Serial != "" {
		t.Fatalf("Admin.Serial = %q, want empty for a bring-your-own certificate", result.Admin.Serial)
	}
	if len(result.Admin.CertPEM) == 0 || result.Admin.Thumbprint == "" {
		t.Fatalf("Admin credential missing cert material: %+v", result.Admin)
	}
}

// ---------------------------------------------------------------------------
// Audit: event shape, gating, and settlement
// ---------------------------------------------------------------------------

// TestOnboardTenant_EmitsAuditRecordOnSuccess pins onboardEvent's shape and
// OnboardTenant's settle(nil) outcome together.
func TestOnboardTenant_EmitsAuditRecordOnSuccess(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	ring := audit.NewRingBuffer(16)
	deps.Audit = ring

	svc := NewTenantOnboardingService(deps)
	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM, IsolationType: tenant.IsolationPrefix,
	}); err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}

	var platform, own []audit.AuditEvent
	for _, ev := range ring.Snapshot() {
		if ev.Action != ActionTenantOnboard {
			continue
		}
		switch ev.TenantID {
		case tenantid.System:
			platform = append(platform, ev)
		case "acme":
			own = append(own, ev)
		default:
			t.Fatalf("tenant.onboard event on tenant %q, want system or acme: %+v", ev.TenantID, ev)
		}
	}
	if len(platform) != 2 {
		t.Fatalf("recorded %d platform tenant.onboard events, want the permitted record and its outcome", len(platform))
	}
	for i, want := range []string{audit.OutcomePermitted, audit.OutcomeSuccess} {
		ev := platform[i]
		if ev.Resource != "tenant:acme" || ev.Outcome != want {
			t.Fatalf("platform event %d = %+v, want Resource=tenant:acme Outcome=%s", i, ev, want)
		}
		if ev.Attributes["isolation_type"] != string(tenant.IsolationPrefix) {
			t.Fatalf("platform event %d isolation_type = %v, want %q", i, ev.Attributes["isolation_type"], tenant.IsolationPrefix)
		}
		// The platform trail holds no tenant username: the admin's identity
		// stays on the tenant's own trail.
		if _, ok := ev.Attributes["admin_username"]; ok {
			t.Fatalf("platform event %d carries admin_username: %v", i, ev.Attributes)
		}
		for k, v := range ev.Attributes {
			if v == "admin" {
				t.Fatalf("platform event %d attribute %s names the tenant admin", i, k)
			}
		}
	}
	if len(own) != 1 || own[0].Outcome != audit.OutcomeSuccess || own[0].Resource != "tenant:acme" ||
		own[0].Attributes["admin_username"] != "admin" {
		t.Fatalf("tenant-trail tenant.onboard events = %+v, want one success naming admin_username=admin", own)
	}
}

// sealedTrailAudit is the audit trail of a node whose tenants' trails live in
// their home groups: an event on the trail of a tenant whose barrier is
// sealed is refused, as the home group's Services lookup refuses it, and is
// never written.
type sealedTrailAudit struct {
	*audit.RingBuffer
	barriers *seal.BarrierRegistry
}

func (a *sealedTrailAudit) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if !tenantid.IsSystem(ev.TenantID) {
		status, err := a.barriers.TenantStatus(ev.TenantID)
		if err != nil {
			return &audit.WriteError{Backend: "home-group", Err: err}
		}
		if status.Sealed {
			return &audit.WriteError{Backend: "home-group", Err: tenant.ErrTenantSealed}
		}
	}
	return a.RingBuffer.Emit(ctx, ev)
}

func (a *sealedTrailAudit) onboardRecords(tenantID string) []audit.AuditEvent {
	var out []audit.AuditEvent
	for _, ev := range a.Snapshot() {
		if ev.Action == ActionTenantOnboard && ev.TenantID == tenantID {
			out = append(out, ev)
		}
	}
	return out
}

// A self-managed barrier tenant's trail is sealed when its onboarding
// answers: the onboarding record naming its first admin waits beside the
// pending admin and lands on the tenant's trail once, when the barrier is
// first up, and never again on a later unseal.
func TestOnboardTenant_SealedTenantTrailGetsItsOnboardingRecordAtUnseal(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.DiscardHandler)
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("onboarding-system-passphrase"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	system, err := seal.NewStorageBarrier(log, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize (system): %v", err)
	}
	reg, _, _ := sealtest.PooledRegistry(t, system)
	// The barrier-ready hook is the node's (lifecycle completePendingTenantAdmin):
	// it files the pending onboarding record once the barrier is up.
	var svc *TenantOnboardingService
	tenants, err := tenant.NewTenantService(seal.NewMemoryBackend(), reg, log,
		tenant.WithBarrierReadyHook(func(ctx context.Context, tenantID string, _ tenant.AdminCompletion) error {
			return svc.EmitPendingOnboardAudit(ctx, tenantID)
		}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	deps := newOnboardingDeps(t)
	deps.Tenants = tenants
	identity := kvstore.NewMemoryKVStore()
	deps.Pending = tenantadmin.NewKVStore(identity)
	deps.PendingAudit = tenantadmin.NewAuditKVStore(identity)
	trail := &sealedTrailAudit{RingBuffer: audit.NewRingBuffer(32), barriers: reg}
	deps.Audit = trail
	svc = NewTenantOnboardingService(deps)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM,
		IsolationType: tenant.IsolationBarrier, BarrierAutoUnseal: false,
	}); err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	onboardRecords := func(tenantID string) []audit.AuditEvent {
		var out []audit.AuditEvent
		for _, ev := range trail.Snapshot() {
			if ev.Action == ActionTenantOnboard && ev.TenantID == tenantID {
				out = append(out, ev)
			}
		}
		return out
	}
	if own := onboardRecords("acme"); len(own) != 0 {
		t.Fatalf("sealed tenant trail took tenant.onboard events %+v", own)
	}

	passphrase := []byte("acme-barrier-passphrase")
	if _, err := tenants.TenantBarrierInitWithStrategy(ctx, "acme", passphrase, 0, 0, seal.StrategyPassphrase, nil); err != nil {
		t.Fatalf("TenantBarrierInitWithStrategy: %v", err)
	}
	// The tenant's own admin seals its barrier and unseals it again.
	adminCtx := tenant.WithTenantID(ctx, "acme")
	if err := tenants.TenantBarrierSeal(adminCtx, "acme"); err != nil {
		t.Fatalf("TenantBarrierSeal: %v", err)
	}
	if err := tenants.TenantBarrierUnseal(adminCtx, "acme", passphrase); err != nil {
		t.Fatalf("TenantBarrierUnseal: %v", err)
	}

	own := onboardRecords("acme")
	if len(own) != 1 || own[0].Outcome != audit.OutcomeSuccess || own[0].Resource != "tenant:acme" ||
		own[0].Attributes["admin_username"] != "admin" {
		t.Fatalf("tenant-trail tenant.onboard events = %+v, want one success naming admin_username=admin", own)
	}
	for _, ev := range onboardRecords(tenantid.System) {
		if _, ok := ev.Attributes["admin_username"]; ok {
			t.Fatalf("platform tenant.onboard event names the admin: %+v", ev)
		}
	}
}

// refuseOnceTrail is a tenant trail that refuses the first event of one
// tenant and takes every event after it.
type refuseOnceTrail struct {
	*audit.RingBuffer
	tenantID string
	refused  bool
}

func (a *refuseOnceTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if ev.TenantID == a.tenantID && !a.refused {
		a.refused = true
		return &audit.WriteError{Backend: "home-group", Err: tenant.ErrTenantSealed}
	}
	return a.RingBuffer.Emit(ctx, ev)
}

// failingLocalTrail is a node-local trail whose write fails for every event
// of one tenant, as the chain file logger fails a write to a full file sink:
// it returns the error and records nothing. Every other event is recorded.
type failingLocalTrail struct {
	*audit.RingBuffer
	tenantID string
}

func (a *failingLocalTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if ev.TenantID == a.tenantID {
		return &audit.WriteError{Backend: "audit.log", Err: syscall.ENOSPC}
	}
	return a.RingBuffer.Emit(ctx, ev)
}

// The node's audit sink is the node-local trail and the tenant's replicated
// trail together. When the tenant's trail refuses the onboarding record, the
// node-local trail has already taken it: the retry of the pending record goes
// to the tenant's trail alone, so the node-local trail holds it once.
func TestOnboardTenant_PendingRecordRetryLeavesOneNodeLocalRecord(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	identity := kvstore.NewMemoryKVStore()
	deps.Pending = tenantadmin.NewKVStore(identity)
	deps.PendingAudit = tenantadmin.NewAuditKVStore(identity)
	local := audit.NewRingBuffer(32)
	trail := &refuseOnceTrail{RingBuffer: audit.NewRingBuffer(32), tenantID: "acme"}
	deps.Audit = audit.NewAggregateLogger(local, trail)
	deps.TenantTrail = trail
	svc := NewTenantOnboardingService(deps)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM,
	}); err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	onboardRecords := func(ring *audit.RingBuffer) []audit.AuditEvent {
		var out []audit.AuditEvent
		for _, ev := range ring.Snapshot() {
			if ev.Action == ActionTenantOnboard && ev.TenantID == "acme" {
				out = append(out, ev)
			}
		}
		return out
	}
	if !trail.refused {
		t.Fatal("the tenant's trail was never offered the onboarding record")
	}
	if got := onboardRecords(trail.RingBuffer); len(got) != 0 {
		t.Fatalf("tenant trail holds %+v before the retry, want nothing", got)
	}

	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("EmitPendingOnboardAudit: %v", err)
	}
	if got := onboardRecords(trail.RingBuffer); len(got) != 1 {
		t.Fatalf("tenant trail holds %d tenant.onboard records after the retry, want 1: %+v", len(got), got)
	}
	if got := onboardRecords(local); len(got) != 1 {
		t.Fatalf("node-local trail holds %d tenant.onboard records, want 1: %+v", len(got), got)
	}
}

// deadlineSpendingSink is a platform audit sink whose first write waits out
// its caller's deadline, as a slow chain or remote sink does, and whose
// later writes record only on a live context, as every real sink does.
type deadlineSpendingSink struct {
	*audit.RingBuffer
	mu      sync.Mutex
	stalled bool
}

func (s *deadlineSpendingSink) Emit(ctx context.Context, ev audit.AuditEvent) error {
	// Only a bounded write stalls: the admission record rides the
	// request's own context, which has no deadline to wait out.
	_, bounded := ctx.Deadline()
	s.mu.Lock()
	stall := bounded && !s.stalled
	if stall {
		s.stalled = true
	}
	s.mu.Unlock()
	if stall {
		<-ctx.Done()
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.RingBuffer.Emit(ctx, ev)
}

// A platform outcome write that spends the whole settle bound must not take
// the tenant's onboarding record with it: the pending record is kept on a
// bound of its own, and the tenant's event reaches the trail (#1576 Codex P1).
func TestOnboardTenant_SlowPlatformSinkKeepsTheTenantRecord(t *testing.T) {
	prev := tenantOnboardingSettleTimeout
	tenantOnboardingSettleTimeout = 50 * time.Millisecond
	t.Cleanup(func() { tenantOnboardingSettleTimeout = prev })

	ctx := context.Background()
	deps := newOnboardingDeps(t)
	identity := kvstore.NewMemoryKVStore()
	deps.Pending = tenantadmin.NewKVStore(identity)
	deps.PendingAudit = tenantadmin.NewAuditKVStore(identity)
	sink := &deadlineSpendingSink{RingBuffer: audit.NewRingBuffer(32)}
	deps.Audit = sink
	svc := NewTenantOnboardingService(deps)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM,
	}); err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	var tenantRecords int
	for _, ev := range sink.Snapshot() {
		if ev.Action == ActionTenantOnboard && ev.TenantID == "acme" && ev.Outcome == audit.OutcomeSuccess {
			tenantRecords++
		}
	}
	if tenantRecords != 1 {
		t.Fatalf("tenant trail holds %d tenant.onboard records after a slow platform write, want 1", tenantRecords)
	}
}

// When the node-local trail fails the write and the tenant's trail takes the
// onboarding record, the record is done: the pending record is deleted, and a
// later retry appends nothing, so the tenant's trail holds it exactly once.
func TestOnboardTenant_NodeLocalRefusalLeavesOneTenantTrailRecord(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	identity := kvstore.NewMemoryKVStore()
	deps.Pending = tenantadmin.NewKVStore(identity)
	pendingAudit := tenantadmin.NewAuditKVStore(identity)
	deps.PendingAudit = pendingAudit
	local := &failingLocalTrail{RingBuffer: audit.NewRingBuffer(32), tenantID: "acme"}
	trail := audit.NewRingBuffer(32)
	deps.Audit = audit.NewAggregateLogger(local, trail)
	deps.LocalTrail = local
	deps.TenantTrail = trail
	svc := NewTenantOnboardingService(deps)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM,
	}); err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	onboardRecords := func(ring *audit.RingBuffer) []audit.AuditEvent {
		var out []audit.AuditEvent
		for _, ev := range ring.Snapshot() {
			if ev.Action == ActionTenantOnboard && ev.TenantID == "acme" {
				out = append(out, ev)
			}
		}
		return out
	}

	record, err := pendingAudit.Get(ctx, "acme")
	if err != nil {
		t.Fatalf("pending audit Get: %v", err)
	}
	if record != nil {
		t.Fatalf("the pending onboarding record is still kept after the tenant's trail took it: %s", record)
	}
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("EmitPendingOnboardAudit: %v", err)
	}
	if got := onboardRecords(trail); len(got) != 1 {
		t.Fatalf("tenant trail holds %d tenant.onboard records, want 1: %+v", len(got), got)
	}
	if got := onboardRecords(local.RingBuffer); len(got) != 0 {
		t.Fatalf("node-local trail holds %+v, want nothing: its write failed", got)
	}
}

// gatedTrail holds the first Emit until every concurrent caller has started,
// so the callers that follow it race the pending record's delete.
type gatedTrail struct {
	*audit.RingBuffer
	started *sync.WaitGroup
	once    sync.Once
}

func (g *gatedTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	g.once.Do(g.started.Wait)
	return g.RingBuffer.Emit(ctx, ev)
}

// Concurrent barrier-ready callbacks for one tenant each retry its pending
// onboarding audit record: the tenant's trail holds it exactly once, and the
// pending record is gone.
func TestEmitPendingOnboardAudit_ConcurrentCallbacksAppendOnce(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	identity := kvstore.NewMemoryKVStore()
	pendingAudit := tenantadmin.NewAuditKVStore(identity)
	deps.PendingAudit = pendingAudit
	const callers = 8
	var started sync.WaitGroup
	started.Add(callers)
	trail := &gatedTrail{RingBuffer: audit.NewRingBuffer(32), started: &started}
	deps.TenantTrail = trail
	svc := NewTenantOnboardingService(deps)

	record, err := json.Marshal(audit.AuditEvent{Action: ActionTenantOnboard, TenantID: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	if err := pendingAudit.Create(ctx, "acme", record); err != nil {
		t.Fatalf("pending audit Create: %v", err)
	}

	errs := make(chan error, callers)
	var done sync.WaitGroup
	for range callers {
		done.Add(1)
		go func() {
			defer done.Done()
			started.Done()
			errs <- svc.EmitPendingOnboardAudit(ctx, "acme")
		}()
	}
	done.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("EmitPendingOnboardAudit: %v", err)
		}
	}
	n := 0
	for _, ev := range trail.Snapshot() {
		if ev.Action == ActionTenantOnboard && ev.TenantID == "acme" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("tenant trail holds %d tenant.onboard records, want exactly 1", n)
	}
	if left, err := pendingAudit.Get(ctx, "acme"); err != nil || left != nil {
		t.Fatalf("pending record after the emits = %q, %v; want none", left, err)
	}
}

// heldTrail holds its first Emit, signalling entered, until release closes;
// later Emits pass straight through.
type heldTrail struct {
	*audit.RingBuffer
	entered chan struct{}
	release chan struct{}
	held    atomic.Bool
}

func (h *heldTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if h.held.CompareAndSwap(false, true) {
		close(h.entered)
		<-h.release
	}
	return h.RingBuffer.Emit(ctx, ev)
}

// Two nodes' onboarding services retry one tenant's pending onboarding
// record over the same replicated store and trail: while the first holds the
// record mid-append, the second leaves it to the first, so the tenant's trail
// holds it exactly once and the pending record is gone.
func TestEmitPendingOnboardAudit_TwoInstancesAppendOnce(t *testing.T) {
	ctx := context.Background()
	identity := kvstore.NewMemoryKVStore()
	trail := &heldTrail{RingBuffer: audit.NewRingBuffer(32), entered: make(chan struct{}), release: make(chan struct{})}
	newInstance := func() *TenantOnboardingService {
		deps := newOnboardingDeps(t)
		deps.PendingAudit = tenantadmin.NewAuditKVStore(identity)
		deps.TenantTrail = trail
		return NewTenantOnboardingService(deps)
	}
	first, second := newInstance(), newInstance()
	pendingAudit := tenantadmin.NewAuditKVStore(identity)

	record, err := json.Marshal(audit.AuditEvent{Action: ActionTenantOnboard, TenantID: "acme", RequestID: "req-1", Timestamp: time.Unix(1700000000, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if err := pendingAudit.Create(ctx, "acme", record); err != nil {
		t.Fatalf("pending audit Create: %v", err)
	}

	firstErr := make(chan error, 1)
	go func() { firstErr <- first.EmitPendingOnboardAudit(ctx, "acme") }()
	<-trail.entered
	if err := second.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("second instance EmitPendingOnboardAudit: %v", err)
	}
	close(trail.release)
	if err := <-firstErr; err != nil {
		t.Fatalf("first instance EmitPendingOnboardAudit: %v", err)
	}

	n := 0
	for _, ev := range trail.Snapshot() {
		if ev.Action == ActionTenantOnboard && ev.TenantID == "acme" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("tenant trail holds %d tenant.onboard records, want exactly 1", n)
	}
	if left, err := pendingAudit.Get(ctx, "acme"); err != nil || left != nil {
		t.Fatalf("pending record after the emits = %q, %v; want none", left, err)
	}
}

// uncertainTrail is a tenant trail whose next Emit ends with its outcome
// unknown (the proposal ran out of time), and which reports whether its
// group appends a retried onboarding event once (audit-append-once).
type uncertainTrail struct {
	*audit.RingBuffer
	failNext   bool
	appendOnce bool
	emits      int
}

func (u *uncertainTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	u.emits++
	if u.failNext {
		u.failNext = false
		return &ProposeError{Err: context.DeadlineExceeded}
	}
	return u.RingBuffer.Emit(ctx, ev)
}

func (u *uncertainTrail) AppendOnceEnabled(context.Context, string) (bool, error) {
	return u.appendOnce, nil
}

// TestEmitPendingOnboardAudit_UncertainAppendWaitsForAppendOnce pins that a
// pending onboarding record whose append ended with its outcome unknown is
// not re-sent while the trail's group lacks audit-append-once -- the first
// append may have committed, and a re-send would chain the event twice --
// and is re-sent, once, when the feature is enabled.
func TestEmitPendingOnboardAudit_UncertainAppendWaitsForAppendOnce(t *testing.T) {
	ctx := context.Background()
	identity := kvstore.NewMemoryKVStore()
	trail := &uncertainTrail{RingBuffer: audit.NewRingBuffer(32), failNext: true}
	deps := newOnboardingDeps(t)
	deps.PendingAudit = tenantadmin.NewAuditKVStore(identity)
	deps.TenantTrail = trail
	svc := NewTenantOnboardingService(deps)
	// The uncertain proposal was lost: it is settled the moment it fails.
	pendingAudit := tenantadmin.NewAuditKVStore(identity)

	record, err := json.Marshal(audit.AuditEvent{Action: ActionTenantOnboard, TenantID: "acme", RequestID: "req-1", Timestamp: time.Unix(1700000000, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if err := pendingAudit.Create(ctx, "acme", record); err != nil {
		t.Fatalf("pending audit Create: %v", err)
	}

	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err == nil {
		t.Fatal("first EmitPendingOnboardAudit: want the uncertain append's error")
	}
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("retry before audit-append-once: %v", err)
	}
	if trail.emits != 1 {
		t.Fatalf("trail saw %d emits before audit-append-once, want 1 (no re-send)", trail.emits)
	}
	if left, err := pendingAudit.Get(ctx, "acme"); err != nil || left == nil {
		t.Fatalf("pending record before audit-append-once = %q, %v; want it kept", left, err)
	}

	trail.appendOnce = true
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("retry after audit-append-once: %v", err)
	}
	if trail.emits != 2 {
		t.Fatalf("trail saw %d emits, want 2", trail.emits)
	}
	if left, err := pendingAudit.Get(ctx, "acme"); err != nil || left != nil {
		t.Fatalf("pending record after the retry = %q, %v; want none", left, err)
	}
}

// TestEmitPendingOnboardAudit_OptInWrapperWaitsForAppendOnce pins the
// production composition: the tenant trail is the OptInAuditLogger wrapping
// the replicated trail, and the wrapper forwards append-once, so a retry of
// an uncertain first proposal is held while AuditAppendOnce is disabled.
func TestEmitPendingOnboardAudit_OptInWrapperWaitsForAppendOnce(t *testing.T) {
	ctx := context.Background()
	identity := kvstore.NewMemoryKVStore()
	trail := &uncertainTrail{RingBuffer: audit.NewRingBuffer(32), failNext: true}
	wrapped := NewOptInAuditLogger(trail, &fakeEntitlementLookup{enabled: map[string]bool{"acme": true}}, false)
	deps := newOnboardingDeps(t)
	deps.PendingAudit = tenantadmin.NewAuditKVStore(identity)
	deps.TenantTrail = wrapped
	svc := NewTenantOnboardingService(deps)
	// The uncertain proposal was lost: it is settled the moment it fails.
	pendingAudit := tenantadmin.NewAuditKVStore(identity)

	record, err := json.Marshal(audit.AuditEvent{Action: ActionTenantOnboard, TenantID: "acme", RequestID: "req-1", Timestamp: time.Unix(1700000000, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if err := pendingAudit.Create(ctx, "acme", record); err != nil {
		t.Fatalf("pending audit Create: %v", err)
	}
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err == nil {
		t.Fatal("first EmitPendingOnboardAudit: want the delayed proposal's error")
	}
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("retry with audit-append-once disabled: %v", err)
	}
	if trail.emits != 1 {
		t.Fatalf("wrapped trail saw %d emits with audit-append-once disabled, want 1 (no re-send)", trail.emits)
	}
	if left, err := pendingAudit.Get(ctx, "acme"); err != nil || left == nil {
		t.Fatalf("pending record = %q, %v; want it kept", left, err)
	}
	trail.appendOnce = true
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("retry after audit-append-once: %v", err)
	}
	if trail.emits != 2 {
		t.Fatalf("wrapped trail saw %d emits, want 2", trail.emits)
	}
}

// delayedTrail models a replicated trail whose first proposal times out but
// stays in flight: it applies later, when applyDelayed runs. Each proposal
// carries the append-once marker the group's gate decides at propose time
// (ReplicatedLogger.Emit), and apply is the real one: each applied proposal
// goes through an audit.Chain, and the event reaches the queryable trail only
// when the chain appended it.
type delayedTrail struct {
	*audit.RingBuffer
	appendOnce bool
	delayNext  bool
	delayed    []audit.AuditEvent
	// applyDelayedFirst applies the delayed proposals when the next
	// proposal arrives, before that proposal applies: the order in which a
	// late unmarked proposal applies after the retry's trail query but
	// before the retry itself.
	applyDelayedFirst bool
	chain             *audit.Chain
	store             *memory.MemoryStorage
	head              uint64
	emits             int
}

func (d *delayedTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	d.emits++
	ev.AppendOnce = d.appendOnce
	if d.delayNext {
		d.delayNext = false
		d.delayed = append(d.delayed, ev)
		return &ProposeError{Err: context.DeadlineExceeded}
	}
	if d.applyDelayedFirst {
		d.applyDelayedFirst = false
		for _, late := range d.delayed {
			if err := d.apply(ctx, late); err != nil {
				return err
			}
		}
		d.delayed = nil
	}
	return d.apply(ctx, ev)
}

func (d *delayedTrail) apply(ctx context.Context, ev audit.AuditEvent) error {
	seq, err := d.chain.Append(d.store, ev.TenantID, ev)
	if err != nil {
		return err
	}
	if seq == d.head {
		return nil
	}
	d.head = seq
	ev.AppendOnce = false
	return d.RingBuffer.Emit(ctx, ev)
}

func (d *delayedTrail) applyDelayed(ctx context.Context, t *testing.T) {
	t.Helper()
	for _, ev := range d.delayed {
		if err := d.apply(ctx, ev); err != nil {
			t.Fatalf("apply delayed proposal: %v", err)
		}
	}
	d.delayed = nil
}

func (d *delayedTrail) AppendOnceEnabled(context.Context, string) (bool, error) {
	return d.appendOnce, nil
}

func (d *delayedTrail) onboardEntries(ctx context.Context, t *testing.T) int {
	t.Helper()
	page, err := d.Query(ctx, audit.Filter{TenantID: "acme", Action: ActionTenantOnboard, Limit: 100})
	if err != nil {
		t.Fatalf("trail Query: %v", err)
	}
	if page == nil {
		return 0
	}
	return len(page.Events)
}

func newDelayedOnboarding(t *testing.T, appendOnce bool) (*TenantOnboardingService, *delayedTrail, tenantadmin.AuditStore) {
	t.Helper()
	identity := kvstore.NewMemoryKVStore()
	trail := &delayedTrail{RingBuffer: audit.NewRingBuffer(32), appendOnce: appendOnce, delayNext: true, chain: audit.NewChain(), store: memory.NewStorage()}
	deps := newOnboardingDeps(t)
	deps.PendingAudit = tenantadmin.NewAuditKVStore(identity)
	deps.TenantTrail = trail
	svc := NewTenantOnboardingService(deps)
	pendingAudit := tenantadmin.NewAuditKVStore(identity)
	record, err := json.Marshal(audit.AuditEvent{Action: ActionTenantOnboard, TenantID: "acme", RequestID: "req-1", Timestamp: time.Unix(1700000000, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if err := pendingAudit.Create(context.Background(), "acme", record); err != nil {
		t.Fatalf("pending audit Create: %v", err)
	}
	return svc, trail, pendingAudit
}

// An uncertain first append proposed before audit-append-once activated is
// unmarked, and it is still in flight when the feature activates. The marked
// retry goes ahead at once -- no elapsed time is taken to mean the first
// proposal was lost -- and applies first; the delayed unmarked proposal then
// applies, finds the marked retry's once-record (vlog.Chain.HasOnce) and
// appends nothing, so one onboarding event remains, the same on every
// replica.
func TestEmitPendingOnboardAudit_UnmarkedUncertainThenMarkedRetryLeavesOne(t *testing.T) {
	ctx := context.Background()
	svc, trail, pendingAudit := newDelayedOnboarding(t, false)

	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err == nil {
		t.Fatal("first EmitPendingOnboardAudit: want the delayed proposal's error")
	}
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("retry before audit-append-once: %v", err)
	}
	if trail.emits != 1 {
		t.Fatalf("trail saw %d emits before audit-append-once, want 1 (the uncertain record waits)", trail.emits)
	}
	trail.appendOnce = true
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("retry after audit-append-once: %v", err)
	}
	if trail.emits != 2 {
		t.Fatalf("trail saw %d emits, want 2 (the marked retry goes ahead)", trail.emits)
	}
	trail.applyDelayed(ctx, t)

	if got := trail.onboardEntries(ctx, t); got != 1 {
		t.Fatalf("trail holds %d onboarding entries, want 1 (the late unmarked proposal finds the marked retry's once-record)", got)
	}
	if left, err := pendingAudit.Get(ctx, "acme"); err != nil || left != nil {
		t.Fatalf("pending record = %q, %v; want it settled and removed", left, err)
	}
}

// The other order: the uncertain unmarked proposal is still in flight when
// the marked retry queries the trail (which answers empty), and applies
// after that query but before the marked retry applies. The marked retry
// then finds the unmarked event in the tenant's event records at apply time
// (vlog.Chain.RecordOnceIfPresent) and appends nothing, so one onboarding
// event remains.
func TestEmitPendingOnboardAudit_UnmarkedAppliesBeforeMarkedRetryLeavesOne(t *testing.T) {
	ctx := context.Background()
	svc, trail, pendingAudit := newDelayedOnboarding(t, false)

	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err == nil {
		t.Fatal("first EmitPendingOnboardAudit: want the delayed proposal's error")
	}
	trail.appendOnce = true
	trail.applyDelayedFirst = true
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("retry after audit-append-once: %v", err)
	}
	if trail.emits != 2 {
		t.Fatalf("trail saw %d emits, want 2 (the marked retry goes ahead)", trail.emits)
	}
	if len(trail.delayed) != 0 {
		t.Fatal("the unmarked proposal did not apply before the marked retry")
	}

	if got := trail.onboardEntries(ctx, t); got != 1 {
		t.Fatalf("trail holds %d onboarding entries, want 1", got)
	}
	page, err := trail.chain.Query(trail.store, "acme", audit.Filter{TenantID: "acme", Action: ActionTenantOnboard, Limit: 100})
	if err != nil {
		t.Fatalf("chain Query: %v", err)
	}
	if page == nil || len(page.Events) != 1 {
		t.Fatalf("replicated chain holds %v onboarding events, want exactly 1", page)
	}
	if left, err := pendingAudit.Get(ctx, "acme"); err != nil || left != nil {
		t.Fatalf("pending record = %q, %v; want it settled and removed", left, err)
	}
}

// An uncertain first append proposed with audit-append-once active is
// marked: its retry goes ahead at once, and apply keeps one of the two.
func TestEmitPendingOnboardAudit_MarkedUncertainRetriesAtOnce(t *testing.T) {
	ctx := context.Background()
	svc, trail, pendingAudit := newDelayedOnboarding(t, true)

	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err == nil {
		t.Fatal("first EmitPendingOnboardAudit: want the delayed proposal's error")
	}
	if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if trail.emits != 2 {
		t.Fatalf("trail saw %d emits, want 2 (the marked retry goes ahead)", trail.emits)
	}
	trail.applyDelayed(ctx, t)

	if got := trail.onboardEntries(ctx, t); got != 1 {
		t.Fatalf("trail holds %d onboarding entries, want 1", got)
	}
	if left, err := pendingAudit.Get(ctx, "acme"); err != nil || left != nil {
		t.Fatalf("pending record = %q, %v; want none", left, err)
	}
}

// queryFailingTrail is a trail that cannot be read.
type queryFailingTrail struct{ *audit.RingBuffer }

func (queryFailingTrail) Query(context.Context, audit.Filter) (*audit.Page, error) {
	return nil, errors.New("trail unreadable")
}

// A retry after an attempt that appended the record but did not delete it
// (a failed delete, or a stop between the two) appends nothing more: the
// trail already holding the record's request id and time is the append. A
// record kept with no request id is appended, and a trail that cannot be
// read keeps the record pending.
func TestEmitPendingOnboardAudit_RetryAfterAppendAppendsNothing(t *testing.T) {
	ctx := context.Background()
	ts := time.Date(2026, 11, 14, 12, 0, 0, 123456789, time.UTC)
	ev := audit.AuditEvent{Action: ActionTenantOnboard, TenantID: "acme", Timestamp: ts, RequestID: "tenant-onboard-1"}

	newSvc := func(t *testing.T, trail audit.AuditLogger, ev audit.AuditEvent) (*TenantOnboardingService, *tenantadmin.AuditKVStore) {
		t.Helper()
		deps := newOnboardingDeps(t)
		pending := tenantadmin.NewAuditKVStore(kvstore.NewMemoryKVStore())
		deps.PendingAudit = pending
		deps.TenantTrail = trail
		record, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		if err := pending.Create(ctx, "acme", record); err != nil {
			t.Fatal(err)
		}
		return NewTenantOnboardingService(deps), pending
	}
	trailEvents := func(t *testing.T, trail audit.AuditLogger) []audit.AuditEvent {
		t.Helper()
		page, err := trail.Query(ctx, audit.Filter{TenantID: "acme"})
		if err != nil {
			t.Fatal(err)
		}
		return page.Events
	}

	t.Run("already appended", func(t *testing.T) {
		trail := audit.NewRingBuffer(8)
		if err := trail.Emit(ctx, ev); err != nil {
			t.Fatal(err)
		}
		svc, pending := newSvc(t, trail, ev)
		if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if got := trailEvents(t, trail); len(got) != 1 {
			t.Fatalf("trail holds %d onboarding records; want 1", len(got))
		}
		if rec, _ := pending.Get(ctx, "acme"); rec != nil {
			t.Fatal("pending record not deleted")
		}
	})

	t.Run("another onboarding at the same time is not this one", func(t *testing.T) {
		trail := audit.NewRingBuffer(8)
		other := ev
		other.RequestID = "tenant-onboard-2"
		if err := trail.Emit(ctx, other); err != nil {
			t.Fatal(err)
		}
		svc, _ := newSvc(t, trail, ev)
		if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if got := trailEvents(t, trail); len(got) != 2 {
			t.Fatalf("trail holds %d onboarding records; want 2", len(got))
		}
	})

	t.Run("no request id", func(t *testing.T) {
		trail := audit.NewRingBuffer(8)
		bare := ev
		bare.RequestID = ""
		svc, _ := newSvc(t, trail, bare)
		if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if got := trailEvents(t, trail); len(got) != 1 {
			t.Fatalf("trail holds %d onboarding records; want 1", len(got))
		}
	})

	t.Run("trail unreadable", func(t *testing.T) {
		trail := queryFailingTrail{audit.NewRingBuffer(8)}
		svc, pending := newSvc(t, trail, ev)
		if err := svc.EmitPendingOnboardAudit(ctx, "acme"); err == nil {
			t.Fatal("an unreadable trail did not fail the retry")
		}
		if rec, _ := pending.Get(ctx, "acme"); rec == nil {
			t.Fatal("the pending record was dropped")
		}
	})
}

// A filed onboarding record carries a request id, the identity a retry
// finds it by.
func TestOnboardEventID_Distinct(t *testing.T) {
	a, b := onboardEventID(), onboardEventID()
	if a == b || !strings.HasPrefix(a, "tenant-onboard-") {
		t.Fatalf("ids %q, %q", a, b)
	}
}

// TestOnboardTenant_AuditGateFailClosedRefusesBeforeProvisioning proves the
// default audit failure policy (FailClosed) refuses the whole operation
// before bootstrap.ProvisionTenant ever runs: the gating record is part of
// the decision, not a receipt for one already made.
func TestOnboardTenant_AuditGateFailClosedRefusesBeforeProvisioning(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	sentinel := errors.New("audit sink unavailable")
	deps.Audit = &refusingAuditLogger{err: sentinel}
	// deps.AuditPolicy left at its zero value: audit.FailClosed.

	svc := NewTenantOnboardingService(deps)
	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	_, err = svc.OnboardTenant(ctx, &OnboardTenantRequest{ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM})
	if err == nil {
		t.Fatal("OnboardTenant with a refusing audit sink under FailClosed = nil error, want a gate refusal")
	}

	if _, getErr := deps.Tenants.GetTenant(ctx, "acme"); getErr == nil {
		t.Fatal("a FailClosed gate refusal must happen before any tenant is created")
	}
}

// TestOnboardTenant_AuditGateFailOpenPermitsDespiteWriteFailure is the
// counterpart: FailOpen tolerates the same write failure and lets
// provisioning proceed.
func TestOnboardTenant_AuditGateFailOpenPermitsDespiteWriteFailure(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	deps.Audit = &refusingAuditLogger{err: errors.New("audit sink unavailable")}
	deps.AuditPolicy = audit.FailOpen

	svc := NewTenantOnboardingService(deps)
	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM})
	if err != nil {
		t.Fatalf("OnboardTenant under FailOpen with a refusing audit sink: %v", err)
	}
	if result.Tenant.ID != "acme" {
		t.Fatalf("Tenant.ID = %q, want acme", result.Tenant.ID)
	}
}

// TestOnboardTenant_SettlesFailureFromProvisioning proves a provisioning
// failure is recorded as a failed onboarding event, keyed by the audit
// component this service names (tenantOnboardingAuditComponent), rather
// than silently dropped.
func TestOnboardTenant_SettlesFailureFromProvisioning(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	ring := audit.NewRingBuffer(16)
	deps.Audit = ring

	svc := NewTenantOnboardingService(deps)
	_, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "acme", AdminUsername: "admin", AdminCSRPEM: []byte("not a csr"),
	})
	if err == nil {
		t.Fatal("OnboardTenant with an unparsable CSR = nil error, want a provisioning failure")
	}

	ev := findEvent(ring.Snapshot(), ActionTenantOnboard)
	if ev == nil {
		t.Fatal("no tenant.onboard event recorded for the failed attempt")
	}
	if ev.Outcome != audit.OutcomeFailure+":onboard-failed" {
		t.Fatalf("event Outcome = %q, want %q", ev.Outcome, audit.OutcomeFailure+":onboard-failed")
	}
	for _, rec := range ring.Snapshot() {
		if rec.TenantID != tenantid.System {
			t.Fatalf("a failed onboarding filed on tenant %q's trail: %+v", rec.TenantID, rec)
		}
		if _, ok := rec.Attributes["admin_username"]; ok {
			t.Fatalf("platform record carries admin_username: %+v", rec)
		}
	}
}

// TestOnboardTenant_AnswersFromCommittedRecordWhenReadsFail covers a tenant
// read that fails once bootstrap.ProvisionTenant has committed the tenant, as
// a linearizable read does on a loaded cluster. The onboarding has happened:
// it must answer with the record it created and the admin's one-time
// certificate, not with the read's error -- a retry of an exclusive
// provisioning is refused as a duplicate, so that certificate could never be
// delivered again.
func TestOnboardTenant_AnswersFromCommittedRecordWhenReadsFail(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	deps.Tenants = &onboardingFailingGetTenant{TenantServicer: deps.Tenants, err: errors.New("read index not ready")}
	ring := audit.NewRingBuffer(16)
	deps.Audit = ring

	svc := NewTenantOnboardingService(deps)
	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{ID: "acme", Name: "Acme", AdminUsername: "admin", AdminCSRPEM: csrPEM})
	if err != nil {
		t.Fatalf("OnboardTenant = %v, want the committed onboarding answered", err)
	}
	if result.Tenant == nil || result.Tenant.ID != "acme" || result.Tenant.Name != "Acme" {
		t.Fatalf("result.Tenant = %+v, want the created acme record", result.Tenant)
	}
	if len(result.Admin.CertPEM) == 0 {
		t.Fatal("result.Admin.CertPEM is empty, want the admin's one-time certificate")
	}

	ev := findEvent(ring.Snapshot(), ActionTenantOnboard)
	if ev == nil || ev.Outcome != audit.OutcomeSuccess {
		t.Fatalf("event = %+v, want a recorded success outcome", ev)
	}
}

// TestOnboardTenant_RefreshesClientTrustBeforeAnswering pins that a create
// rebuilds this node's client trust once the tenant is committed and before
// it answers, so the handshake that follows the answer admits the admin
// certificate it carries (run 53320: the next request was refused with
// "certificate signed by unknown authority").
func TestOnboardTenant_RefreshesClientTrustBeforeAnswering(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	var calls int
	var committedAtRefresh bool
	deps.ClientTrust = ClientTrustRefresherFunc(func(ctx context.Context) error {
		calls++
		_, err := deps.Tenants.GetTenant(ctx, "acme")
		committedAtRefresh = err == nil
		return nil
	})
	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	svc := NewTenantOnboardingService(deps)
	if _, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM,
	}); err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	if calls != 1 {
		t.Fatalf("client trust refreshed %d times before the answer, want 1", calls)
	}
	if !committedAtRefresh {
		t.Fatal("client trust refreshed before the tenant was committed, want after")
	}
}

// TestOnboardTenant_ClientTrustRefreshFailureStillAnswers pins that a failed
// rebuild does not turn a committed create into an error: it is logged, and
// the node's periodic rebuild admits the certificate. A create the
// provisioning refused rebuilds nothing.
func TestOnboardTenant_ClientTrustRefreshFailureStillAnswers(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	var logs bytes.Buffer
	deps.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	var calls int
	deps.ClientTrust = ClientTrustRefresherFunc(func(context.Context) error {
		calls++
		return errors.New("rebuild failed")
	})
	svc := NewTenantOnboardingService(deps)

	if _, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "refused", AdminUsername: "admin", AdminCSRPEM: []byte("not a csr"),
	}); err == nil {
		t.Fatal("OnboardTenant with an unparsable CSR = nil error, want a provisioning failure")
	}
	if calls != 0 {
		t.Fatalf("a refused create refreshed client trust %d times, want 0", calls)
	}

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "acme", AdminUsername: "admin", AdminCSRPEM: csrPEM,
	})
	if err != nil {
		t.Fatalf("OnboardTenant with a failing client-trust rebuild: %v, want the committed tenant", err)
	}
	if result.Tenant == nil || result.Tenant.ID != "acme" || len(result.Admin.CertPEM) == 0 {
		t.Fatalf("result = %+v, want the committed tenant and its admin certificate", result)
	}
	if calls != 1 {
		t.Fatalf("client trust refreshed %d times, want 1", calls)
	}
	if out := logs.String(); !strings.Contains(out, "client trust not rebuilt") || !strings.Contains(out, "rebuild failed") {
		t.Fatalf("log = %q, want the failed rebuild reported", out)
	}
}

// TestOnboardTenant_AnswersWithTheCommittedRecord proves the create answers
// with the record its CreateTenant committed and does not read the tenant
// back: a read after the commit spent the request's budget on one more raft
// read, and when it failed it reported a tenant that existed as not created.
func TestOnboardTenant_AnswersWithTheCommittedRecord(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	deps.Tenants = &committedOnlyTenants{TenantServicer: deps.Tenants}
	ring := audit.NewRingBuffer(16)
	deps.Audit = ring

	svc := NewTenantOnboardingService(deps)
	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{ID: "acme", Name: "Acme Corp", AdminUsername: "admin", AdminCSRPEM: csrPEM})
	if err != nil {
		t.Fatalf("OnboardTenant = %v, want the committed record without a read-back", err)
	}
	if result.Tenant == nil || result.Tenant.ID != "acme" || result.Tenant.Name != "Acme Corp" || result.Tenant.CreatedAt.IsZero() {
		t.Fatalf("Tenant = %+v, want the committed acme record", result.Tenant)
	}

	ev := findEvent(ring.Snapshot(), ActionTenantOnboard)
	if ev == nil || ev.Outcome != audit.OutcomeSuccess {
		t.Fatalf("event = %+v, want a recorded success outcome", ev)
	}
}

// onboardingStallingCreate wraps a real tenant.TenantServicer and stalls
// CreateTenant until its context ends, as a tenant-record proposal does while
// the system shard has no leader.
type onboardingStallingCreate struct {
	tenant.TenantServicer
}

func (f *onboardingStallingCreate) CreateTenant(ctx context.Context, _, _ string, _ tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// onboardWithin runs OnboardTenant and fails the test if it does not answer
// within createDeadlineWatchdog.
func onboardWithin(t *testing.T, svc *TenantOnboardingService, ctx context.Context) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{ID: "acme", AdminUsername: "admin", AdminCSRPEM: onboardingCSR(t)})
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(createDeadlineWatchdog):
		t.Fatalf("OnboardTenant did not answer within %v: it is not bounded by the service's deadline", createDeadlineWatchdog)
		return nil
	}
}

// onboardingCSR returns a fresh admin CSR.
func onboardingCSR(t *testing.T) []byte {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	return csrPEM
}

func TestOnboardTenant_StalledConsensus_AnswersWithinServiceDeadline(t *testing.T) {
	deps := newOnboardingDeps(t)
	deps.Tenants = &onboardingStallingCreate{TenantServicer: deps.Tenants}
	deps.Timeout = 50 * time.Millisecond
	ring := audit.NewRingBuffer(16)
	deps.Audit = ring

	err := onboardWithin(t, NewTenantOnboardingService(deps), context.Background())

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the service deadline's context.DeadlineExceeded", err)
	}
	ev := findEvent(ring.Snapshot(), ActionTenantOnboard)
	if ev == nil || ev.Outcome != audit.OutcomeFailure+":onboard-failed" {
		t.Fatalf("event = %+v, want the cut-short onboarding recorded as a failure", ev)
	}
}

func TestOnboardTenant_CallerSoonerDeadlineApplies(t *testing.T) {
	deps := newOnboardingDeps(t)
	deps.Tenants = &onboardingStallingCreate{TenantServicer: deps.Tenants}
	deps.Timeout = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)

	err := onboardWithin(t, NewTenantOnboardingService(deps), ctx)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the caller's context.Canceled", err)
	}
}

func TestNewTenantOnboardingService_TimeoutDefaultsAndOverrides(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		want    time.Duration
	}{
		{"default", 0, DefaultTenantOnboardingTimeout},
		{"negative ignored", -time.Second, DefaultTenantOnboardingTimeout},
		{"override", 3 * time.Second, 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := NewTenantOnboardingService(TenantOnboardingDeps{Timeout: tc.timeout})
			if svc.timeout != tc.want {
				t.Fatalf("timeout = %v, want %v", svc.timeout, tc.want)
			}
		})
	}
}

// TestOnboardTenant_AnswersBeforeAStalledAdminStep proves a system-managed
// (auto-unseal) barrier tenant's create answers inside the request's budget
// with the record it committed while the admin's account creation is
// stalled, and that the account is created once the stall clears, after the
// request's context has ended: the admin step runs after the answer, on its
// own bound, never on the request's.
func TestOnboardTenant_AnswersBeforeAStalledAdminStep(t *testing.T) {
	deps := newOnboardingDeps(t)
	users := &stallingAdminUsers{UserServicer: deps.Users, entered: make(chan struct{}), release: make(chan struct{})}
	deps.Users = users
	deps.Tenants = &committedOnlyTenants{TenantServicer: deps.Tenants, autoUnseal: true}
	pending := &signallingPendingAdmins{Store: tenantadmin.NewKVStore(kvstore.NewMemoryKVStore()), deleted: make(chan struct{})}
	deps.Pending = pending
	ring := audit.NewRingBuffer(16)
	deps.Audit = ring

	svc := NewTenantOnboardingService(deps)
	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	// The budget every transport gives a tenant create.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	type answer struct {
		result *OnboardTenantResult
		err    error
	}
	answered := make(chan answer, 1)
	go func() {
		result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
			ID: "acme", Name: "Acme Corp", IsolationType: tenant.IsolationBarrier, BarrierAutoUnseal: true,
			AdminUsername: "admin", AdminCSRPEM: csrPEM,
		})
		answered <- answer{result, err}
	}()
	var got answer
	select {
	case got = <-answered:
	case <-ctx.Done():
		close(users.release)
		t.Fatal("OnboardTenant did not answer inside the request's budget while the admin step stalled")
	}
	// The request is over: its handler's deferred cancel ends its context.
	cancel()

	if got.err != nil {
		t.Fatalf("OnboardTenant: %v", got.err)
	}
	if got.result.Tenant == nil || got.result.Tenant.ID != "acme" || !got.result.Tenant.BarrierAutoUnseal || got.result.Tenant.IsolationType != tenant.IsolationBarrier {
		t.Fatalf("Tenant = %+v, want the committed acme barrier record", got.result.Tenant)
	}
	if got.result.Admin.AwaitsBarrierInit {
		t.Error("Admin.AwaitsBarrierInit = true, want false: a system-managed barrier awaits no initialization")
	}
	if got.result.Admin.UserID != 0 || len(got.result.Admin.CertPEM) == 0 || got.result.Admin.Thumbprint == "" {
		t.Errorf("Admin = %+v, want the issued certificate and no account id yet", got.result.Admin)
	}
	if ev := findEvent(ring.Snapshot(), ActionTenantOnboard); ev == nil || ev.Outcome != audit.OutcomeSuccess {
		t.Fatalf("event = %+v, want a recorded success outcome", ev)
	}

	select {
	case <-users.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the admin step never started after the create answered")
	}
	close(users.release)
	select {
	case <-pending.deleted:
	case <-time.After(10 * time.Second):
		t.Fatal("the pending admin was not completed after its stalled step was released")
	}
	admin, err := users.UserServicer.GetUserByUsername(context.Background(), "acme", "admin")
	if err != nil {
		t.Fatalf("GetUserByUsername(acme, admin): %v", err)
	}
	if !slices.Contains(admin.RoleIDs, role.SystemRoleID("acme", role.RoleNameAdmin)) {
		t.Fatalf("admin RoleIDs = %v, want the tenant's Admin role", admin.RoleIDs)
	}
}

// recordingPinner records each barrier anchor it is asked to pin.
type recordingPinner struct {
	pins map[clusterseal.Barrier]string
}

func (p *recordingPinner) PinFirstAdmin(_ context.Context, b clusterseal.Barrier, thumbprint string) error {
	if p.pins == nil {
		p.pins = map[clusterseal.Barrier]string{}
	}
	p.pins[b] = thumbprint
	return nil
}

// TestOnboardTenant_PinsEveryFirstAdminAsItsEpochOneAnchor proves the
// TenantOnboardingDeps.BarrierAnchors seam reaches bootstrap: the pending
// first admin of a tenant behind its own barrier is pinned as that barrier's
// epoch-1 anchor, and so is a prefix tenant's, whose placement policy is
// verified against the same pin.
func TestOnboardTenant_PinsEveryFirstAdminAsItsEpochOneAnchor(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	deps.Pending = tenantadmin.NewKVStore(kvstore.NewMemoryKVStore())
	pins := &recordingPinner{}
	deps.BarrierAnchors = pins
	svc := NewTenantOnboardingService(deps)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	isolated, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "isolated", AdminUsername: "admin", AdminCSRPEM: csrPEM, IsolationType: tenant.IsolationVolume,
	})
	if err != nil {
		t.Fatalf("OnboardTenant(isolated): %v", err)
	}
	shared, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "shared", AdminUsername: "admin", AdminCSRPEM: csrPEM, IsolationType: tenant.IsolationPrefix,
	})
	if err != nil {
		t.Fatalf("OnboardTenant(shared): %v", err)
	}
	want := map[clusterseal.Barrier]string{
		clusterseal.TenantBarrier("isolated"): isolated.Admin.Thumbprint,
		clusterseal.TenantBarrier("shared"):   shared.Admin.Thumbprint,
	}
	if shared.Admin.Thumbprint == "" || isolated.Admin.Thumbprint == "" || !maps.Equal(pins.pins, want) {
		t.Fatalf("pinned anchors = %v, want %v", pins.pins, want)
	}
}

// countingSigner is a firstboot.CertSigner that signs through a real signer
// and records the tenant of every CSR it was handed, so a test can tell which
// of the two configured signers the onboarding path actually used.
type countingSigner struct {
	inner   firstboot.CertSigner
	tenants []string
}

func (s *countingSigner) SignAdminCSR(ctx context.Context, tenantID, subject string, csrPEM []byte) ([]byte, error) {
	s.tenants = append(s.tenants, tenantID)
	return s.inner.SignAdminCSR(ctx, tenantID, subject, csrPEM)
}

// TestOnboardTenant_PendingAdminSignerSignsBehindBarrierAdmins proves the
// TenantOnboardingDeps.PendingAdminSigner seam reaches bootstrap: an admin
// whose tenant keeps its IAM behind its own barrier is signed by it, and a
// prefix tenant's admin is not.
func TestOnboardTenant_PendingAdminSignerSignsBehindBarrierAdmins(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	deps.Pending = tenantadmin.NewKVStore(kvstore.NewMemoryKVStore())
	pending := &countingSigner{inner: &bootstrap.KeyBSigner{Certs: deps.Certs}}
	deps.PendingAdminSigner = pending
	svc := NewTenantOnboardingService(deps)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id        string
		isolation tenant.IsolationType
	}{
		{"isolated", tenant.IsolationVolume},
		{"shared", tenant.IsolationPrefix},
	} {
		result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
			ID: tc.id, AdminUsername: "admin", AdminCSRPEM: csrPEM, IsolationType: tc.isolation,
		})
		if err != nil {
			t.Fatalf("OnboardTenant(%s): %v", tc.id, err)
		}
		if len(result.Admin.CertPEM) == 0 {
			t.Fatalf("OnboardTenant(%s) returned no admin certificate", tc.id)
		}
	}
	if !slices.Equal(pending.tenants, []string{"isolated"}) {
		t.Fatalf("PendingAdminSigner signed for tenants %v, want only [isolated]", pending.tenants)
	}
}

// TestOnboardTenant_SelfManagedCSRWithoutPendingAdminSignerRefused: a node
// with no cluster CA key composes no PendingAdminSigner, and a self-managed
// isolated tenant's Key B is sealed at create, so its first-admin CSR is
// refused as system first boot refuses one, before the tenant exists.
func TestOnboardTenant_SelfManagedCSRWithoutPendingAdminSignerRefused(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	deps.Pending = tenantadmin.NewKVStore(kvstore.NewMemoryKVStore())
	deps.PendingAdminSigner = nil
	svc := NewTenantOnboardingService(deps)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "isolated", AdminUsername: "admin", AdminCSRPEM: csrPEM, IsolationType: tenant.IsolationVolume,
	})
	var requiresCA *ceremony.AdminCredentialRequiresCAError
	if !errors.As(err, &requiresCA) {
		t.Fatalf("OnboardTenant = %v, want *ceremony.AdminCredentialRequiresCAError", err)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "isolated"); err == nil {
		t.Fatal("the tenant exists after a refused onboarding, want it never created")
	}
}

// TestOnboardTenant_SystemManagedCSRWithoutPendingAdminSignerSignsWithKeyB: on
// a node with no cluster CA key, a system-managed barrier serves from create,
// so its pending admin's CSR is signed by the tenant's own Key B CA.
func TestOnboardTenant_SystemManagedCSRWithoutPendingAdminSignerSignsWithKeyB(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	deps.Pending = tenantadmin.NewKVStore(kvstore.NewMemoryKVStore())
	deps.PendingAdminSigner = nil
	svc := NewTenantOnboardingService(deps)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}
	result, err := svc.OnboardTenant(ctx, &OnboardTenantRequest{
		ID: "isolated", AdminUsername: "admin", AdminCSRPEM: csrPEM,
		IsolationType: tenant.IsolationVolume, BarrierAutoUnseal: true,
	})
	if err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	if len(result.Admin.CertPEM) == 0 {
		t.Fatal("OnboardTenant returned no admin certificate")
	}
	provider := deps.Certs.(*cert.DefaultCertProvider)
	caPEMs, err := provider.CACertPEMs(ctx)
	if err != nil {
		t.Fatalf("CACertPEMs: %v", err)
	}
	admin := parseOnboardingPEMCert(t, result.Admin.CertPEM)
	var issuer *x509.Certificate
	for _, caPEM := range caPEMs {
		if ca := parseOnboardingPEMCert(t, caPEM); admin.CheckSignatureFrom(ca) == nil {
			issuer = ca
			break
		}
	}
	if issuer == nil {
		t.Fatal("admin certificate is signed by no registered Key B CA")
	}
	if ok, err := provider.IsTenantIssuer(ctx, "isolated", issuer); err != nil || !ok {
		t.Fatalf("IsTenantIssuer(isolated) = %v, %v; want the admin certificate signed by the tenant's own Key B CA", ok, err)
	}
}

// parseOnboardingPEMCert parses the first certificate in pemBytes.
func parseOnboardingPEMCert(t *testing.T, pemBytes []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		t.Fatal("no PEM block")
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return c
}

// TestRaftHostClosed checks the closed-host check completeAdmin hands
// bootstrap against go-quicraft's sentinel as a read through the host
// returns it, and refuses an error that only reads alike.
func TestRaftHostClosed(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{quicraft.ErrClosed, true},
		{fmt.Errorf("get pending admin: %w", quicraft.ErrClosed), true},
		{errors.Join(errors.New("get pending admin"), quicraft.ErrClosed), true},
		{errors.New("quicraft: host closed"), false},
		{tenant.ErrTenantSealed, false},
		{nil, false},
	} {
		if got := raftHostClosed(tc.err); got != tc.want {
			t.Errorf("raftHostClosed(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

// policyTestKV is an in-memory barrierinit.KV whose guarded writes to keys
// under failPrefix fail with failErr.
type policyTestKV struct {
	mu         sync.Mutex
	m          map[string][]byte
	failPrefix string
	failErr    error
}

func (k *policyTestKV) Get(_ context.Context, key string) ([]byte, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.m[key]
	return v, ok, nil
}

func (k *policyTestKV) PutIf(_ context.Context, key string, expected, value []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.failErr != nil && strings.HasPrefix(key, k.failPrefix) {
		return false, k.failErr
	}
	if string(k.m[key]) != string(expected) {
		return false, nil
	}
	k.m[key] = value
	return true, nil
}

func (k *policyTestKV) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := map[string][]byte{}
	for key, v := range maps.All(k.m) {
		if strings.HasPrefix(key, prefix) {
			out[key] = v
		}
	}
	return out, nil
}

// fail makes guarded writes under prefix fail with err; nil heals them.
func (k *policyTestKV) fail(prefix string, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.failPrefix, k.failErr = prefix, err
}

// homeFunc is a bootstrap.HomeEnsurer over a function.
type homeFunc func(ctx context.Context, tenantID string) error

func (f homeFunc) EnsureHome(ctx context.Context, tenantID string) error { return f(ctx, tenantID) }

// policyOnboarding is an onboarding service over one system store holding the
// first admins' pins and the placement policies verified against them.
type policyOnboarding struct {
	kv       *policyTestKV
	pins     *barrierinit.Pins
	policies *placementpolicy.Service
	deps     TenantOnboardingDeps
}

func newPolicyOnboarding(t *testing.T) *policyOnboarding {
	t.Helper()
	kv := &policyTestKV{m: map[string][]byte{}}
	pins := barrierinit.NewPins(kv)
	policies := placementpolicy.NewService(placementpolicy.NewBook(kv, nil),
		func(ctx context.Context, tenantID string) (barrierinit.Anchors, error) {
			a, err := pins.Anchors(ctx, clusterseal.TenantBarrier(tenantID))
			a.At = time.Now()
			return a, err
		}, placementpolicy.DefaultAlgorithms(),
		func(context.Context) ([]string, error) { return []string{"node-1"}, nil }, nil, nil, nil)
	deps := newOnboardingDeps(t)
	deps.BarrierAnchors = pins
	deps.PlacementPolicies = policies
	return &policyOnboarding{kv: kv, pins: pins, policies: policies, deps: deps}
}

// policyRequest is a prefix tenant's create with a new admin's CSR and the
// placement policy that admin signed.
func policyRequest(t *testing.T, tenantID string) *OnboardTenantRequest {
	t.Helper()
	keyPEM, csrPEM, err := certtest.NewCSR("admin")
	if err != nil {
		t.Fatalf("admin CSR: %v", err)
	}
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		t.Fatal("admin key: no PEM block")
	}
	key, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		t.Fatalf("admin key: %v", err)
	}
	signed, err := placementpolicy.Sign(key, placementpolicy.Policy{
		Tenant: tenantID, Epoch: 1, IssuedAt: time.Now().Add(-time.Minute).Unix(), Nodes: []string{"node-1"},
	})
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	raw, err := signed.Marshal()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return &OnboardTenantRequest{
		ID: tenantID, AdminUsername: "admin", AdminCSRPEM: csrPEM,
		IsolationType: tenant.IsolationPrefix, PlacementPolicy: raw,
	}
}

// The policy a prefix tenant is created with reads back verified: onboarding
// itself pins the first admin that signed it.
func TestOnboardTenant_CreatedPolicyVerifiesOnGet(t *testing.T) {
	ctx := context.Background()
	p := newPolicyOnboarding(t)
	result, err := NewTenantOnboardingService(p.deps).OnboardTenant(ctx, policyRequest(t, "acme"))
	if err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	got, found, err := p.policies.Get(ctx, "acme")
	if err != nil || !found || got.Epoch != 1 {
		t.Fatalf("Get after create = %+v, %v, %v; want the created policy", got, found, err)
	}
	pinned, err := p.pins.FirstAdmin(ctx, clusterseal.TenantBarrier("acme"))
	if err != nil || pinned != result.Admin.Thumbprint {
		t.Fatalf("pinned first admin = %q, %v; want %q", pinned, err, result.Admin.Thumbprint)
	}
}

// A tenant's home is the first thing placed for it, so its policy is readable
// before the home is ensured.
func TestOnboardTenant_PolicyIsRecordedBeforeTheHome(t *testing.T) {
	ctx := context.Background()
	p := newPolicyOnboarding(t)
	ensured := 0
	p.deps.Homes = homeFunc(func(ctx context.Context, tenantID string) error {
		ensured++
		if _, found, err := p.policies.Get(ctx, tenantID); err != nil || !found {
			t.Errorf("policy when the home is ensured: found %v, %v; want it recorded", found, err)
		}
		return nil
	})
	if _, err := NewTenantOnboardingService(p.deps).OnboardTenant(ctx, policyRequest(t, "acme")); err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	if ensured != 1 {
		t.Fatalf("EnsureHome ran %d times, want 1", ensured)
	}
}

// A policy that cannot be recorded undoes the create: no tenant is left
// active without the policy it asked for, and no home is placed for it.
func TestOnboardTenant_FailedPolicyClaimUndoesTheCreate(t *testing.T) {
	ctx := context.Background()
	p := newPolicyOnboarding(t)
	storeErr := errors.New("system store unavailable")
	p.kv.fail(placementpolicy.Prefix, storeErr)
	p.deps.Homes = homeFunc(func(context.Context, string) error {
		t.Error("a home was placed for a tenant whose policy was not recorded")
		return nil
	})
	_, err := NewTenantOnboardingService(p.deps).OnboardTenant(ctx, policyRequest(t, "acme"))
	var refused *TenantPlacementPolicyError
	if !errors.As(err, &refused) || refused.TenantID != "acme" || !errors.Is(err, storeErr) {
		t.Fatalf("OnboardTenant = %v; want *TenantPlacementPolicyError wrapping the store's error", err)
	}
	if info, err := p.deps.Tenants.GetTenant(ctx, "acme"); err == nil {
		t.Fatalf("the tenant remains after its create failed: %+v", info)
	}
}

// A provisioning that fails after the claim takes the policy back with the
// tenant.
func TestOnboardTenant_FailedHomeReleasesThePolicy(t *testing.T) {
	ctx := context.Background()
	p := newPolicyOnboarding(t)
	homeErr := errors.New("no quorum")
	p.deps.Homes = homeFunc(func(context.Context, string) error { return homeErr })
	if _, err := NewTenantOnboardingService(p.deps).OnboardTenant(ctx, policyRequest(t, "acme")); !errors.Is(err, homeErr) {
		t.Fatalf("OnboardTenant = %v; want the home's error", err)
	}
	if got, found, err := p.policies.Get(ctx, "acme"); err != nil || found {
		t.Fatalf("Get after an undone create = %+v, %v, %v; want no policy", got, found, err)
	}
	// The next policy of a tenant with that id is a first claim again.
	req := policyRequest(t, "acme")
	admin, err := adminPublicKey(req)
	if err != nil {
		t.Fatal(err)
	}
	created, err := p.policies.CheckCreate(ctx, "acme", req.PlacementPolicy, admin)
	if err != nil {
		t.Fatalf("CheckCreate: %v", err)
	}
	if err := p.policies.Claim(ctx, created); err != nil {
		t.Fatalf("claim after an undone create: %v", err)
	}
}

// The policy check reads cluster state, so the service's own bound covers it:
// a caller with no deadline still gets an answer.
func TestOnboardTenant_PolicyCheckIsBounded(t *testing.T) {
	p := newPolicyOnboarding(t)
	p.deps.Timeout = 20 * time.Millisecond
	bounded := true
	p.deps.PlacementPolicies = placementpolicy.NewService(placementpolicy.NewBook(p.kv, nil), nil,
		placementpolicy.DefaultAlgorithms(), func(ctx context.Context) ([]string, error) {
			if _, bounded = ctx.Deadline(); !bounded {
				return nil, context.DeadlineExceeded
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}, nil, nil, nil)
	_, err := NewTenantOnboardingService(p.deps).OnboardTenant(context.Background(), policyRequest(t, "acme"))
	if !bounded {
		t.Fatal("the policy check ran with no deadline")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("OnboardTenant = %v; want context.DeadlineExceeded", err)
	}
}
