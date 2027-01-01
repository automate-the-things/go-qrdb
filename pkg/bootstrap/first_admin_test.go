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

package bootstrap

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"maps"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// watchedTenants is a real tenant service (it runs a first-admin binder and
// undoes the create when the binder fails) that also reports whether its
// CreateTenant has returned, so a test can see a step ran inside the create.
type watchedTenants struct {
	tenant.TenantServicer
	returned bool
}

func newWatchedTenants(t *testing.T) *watchedTenants {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), discardLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	return &watchedTenants{TenantServicer: svc}
}

func (w *watchedTenants) CreateTenant(ctx context.Context, id, name string, isolation tenant.IsolationType, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	w.returned = false
	info, err := w.TenantServicer.CreateTenant(ctx, id, name, isolation, opts...)
	w.returned = true
	return info, err
}

func (w *watchedTenants) UndoCreateTenant(ctx context.Context, id string) error {
	return w.TenantServicer.(interface {
		UndoCreateTenant(context.Context, string) error
	}).UndoCreateTenant(ctx, id)
}

// hookedUsers is fakeUsers with a hook on each create and delete.
type hookedUsers struct {
	*fakeUsers
	onCreate func(ctx context.Context)
	onDelete func(ctx context.Context)
}

func (h *hookedUsers) CreateUser(ctx context.Context, req *user.CreateUserRequest) (*user.User, error) {
	if h.onCreate != nil {
		h.onCreate(ctx)
	}
	return h.fakeUsers.CreateUser(ctx, req)
}

func (h *hookedUsers) DeleteUser(ctx context.Context, id uint64) error {
	if h.onDelete != nil {
		h.onDelete(ctx)
	}
	return h.fakeUsers.DeleteUser(ctx, id)
}

// hookedPins is pinDouble with a hook on each pin.
type hookedPins struct {
	*pinDouble
	onPin func(ctx context.Context)
}

func (h *hookedPins) PinFirstAdmin(ctx context.Context, b clusterseal.Barrier, thumbprint string) error {
	if h.onPin != nil {
		h.onPin(ctx)
	}
	return h.pinDouble.PinFirstAdmin(ctx, b, thumbprint)
}

func TestProvisionTenant_RefusesEmptyAdminUsername(t *testing.T) {
	tenants, users := &fakeTenants{}, &fakeUsers{}
	_, err := ProvisionTenant(context.Background(), TenantProvisionConfig{
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	var want *AdminUsernameRequiredError
	if !errors.As(err, &want) {
		t.Fatalf("ProvisionTenant = %v, want *AdminUsernameRequiredError", err)
	}
	if want.TenantID != "acme" {
		t.Errorf("TenantID = %q, want acme", want.TenantID)
	}
	if len(tenants.createCalls) != 0 || len(users.createCalls) != 0 {
		t.Errorf("tenant creates = %d, user creates = %d; want nothing written",
			len(tenants.createCalls), len(users.createCalls))
	}
}

func TestProvisionTenant_NonExclusiveFreshCreateUndoneOnAdminFailure(t *testing.T) {
	ctx := context.Background()
	tenants := newWatchedTenants(t)
	bindRefused := errors.New("binding refused")
	var deletes, recordAtDelete int
	users := &hookedUsers{fakeUsers: &fakeUsers{}, onDelete: func(ctx context.Context) {
		deletes++
		if _, err := tenants.GetTenant(ctx, "acme"); err == nil {
			recordAtDelete++
		}
	}}

	_, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{err: bindRefused},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	var undone *ProvisioningUndoneError
	if !errors.As(err, &undone) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError", err)
	}
	if !errors.Is(err, bindRefused) {
		t.Errorf("ProvisionTenant = %v, want it to wrap the binding failure", err)
	}
	if len(undone.UndoFailures) != 0 {
		t.Errorf("UndoFailures = %v, want none", undone.UndoFailures)
	}
	if deletes != 1 || recordAtDelete != 1 {
		t.Errorf("admin deletes = %d (record present at %d); want 1, before the record is undone", deletes, recordAtDelete)
	}
	if _, err := tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Errorf("GetTenant after the failed provisioning = %v, want ErrTenantNotFound", err)
	}
}

// cancellingBinder cancels the caller's request and then refuses the
// binding: the binder fails after the request is gone.
type cancellingBinder struct {
	cancel context.CancelFunc
	err    error
}

func (b *cancellingBinder) BindAdminCert(context.Context, string, uint64, string) error {
	b.cancel()
	return b.err
}

func TestProvisionTenant_CancelledRequestUndoesCredentialsAndRecord(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tenants := newWatchedTenants(t)
	bindRefused := errors.New("binding refused")
	var deletes int
	var deleteCtxErr error
	users := &hookedUsers{fakeUsers: &fakeUsers{}, onDelete: func(ctx context.Context) {
		deletes++
		deleteCtxErr = ctx.Err()
	}}

	_, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &cancellingBinder{cancel: cancel, err: bindRefused},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	if ctx.Err() == nil {
		t.Fatal("the caller's context is live after the binder failed; the test does not exercise a cancelled request")
	}
	var undone *ProvisioningUndoneError
	if !errors.As(err, &undone) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError", err)
	}
	if len(undone.UndoFailures) != 0 {
		t.Errorf("UndoFailures = %v, want none", undone.UndoFailures)
	}
	if deletes != 1 || deleteCtxErr != nil {
		t.Errorf("admin deletes = %d on a context with err %v; want 1 on a live context", deletes, deleteCtxErr)
	}
	if _, err := tenants.GetTenant(context.Background(), "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Errorf("GetTenant after the cancelled provisioning = %v, want ErrTenantNotFound", err)
	}
}

func TestProvisionTenant_PrefixAdminBoundBeforeReturn(t *testing.T) {
	// The caller is in the system tenant and holds no grant in the new one.
	ctx := tenant.WithTenantID(context.Background(), "system")
	tenants := newWatchedTenants(t)
	var createdIn string
	createdInsideCreate := false
	users := &hookedUsers{fakeUsers: &fakeUsers{}, onCreate: func(ctx context.Context) {
		createdIn = tenant.FromContext(ctx)
		createdInsideCreate = !tenants.returned
	}}
	binder := &fakeBinder{}

	result, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: binder,
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	if err != nil {
		t.Fatalf("ProvisionTenant: %v", err)
	}
	if !createdInsideCreate {
		t.Error("the admin was created after CreateTenant returned, want inside the create")
	}
	if createdIn != "acme" {
		t.Errorf("admin created in tenant %q, want acme", createdIn)
	}
	if binder.calls != 1 || result.AdminCertThumbprint == "" || binder.thumbprint != result.AdminCertThumbprint {
		t.Errorf("certificate binds = %d (thumbprint %q, result %q), want the admin's bound once",
			binder.calls, binder.thumbprint, result.AdminCertThumbprint)
	}
	if result.AdminUserID == 0 {
		t.Error("AdminUserID = 0, want the bound admin")
	}
	if got := tenant.FromContext(ctx); got != "system" {
		t.Errorf("caller's context now in tenant %q", got)
	}
}

// csrKeySigner is an admin signer that, as a CA does, certifies the CSR's own
// key: the first admin is pinned by that key before its certificate exists.
type csrKeySigner struct{}

func (csrKeySigner) SignAdminCSR(_ context.Context, _, username string, csrPEM []byte) ([]byte, error) {
	block, _ := pem.Decode(csrPEM)
	if block == nil {
		return nil, errors.New("CSR: no PEM block")
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: username},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, csr.PublicKey, key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil
}

func TestProvisionTenant_BehindBarrierRecordsPendingAndPinAtCreate(t *testing.T) {
	ctx := context.Background()
	tenants := newWatchedTenants(t)
	pending := tenantadmin.NewKVStore(kvstore.NewMemoryKVStore())
	var pinnedInsideCreate, recordAtPin bool
	pins := &hookedPins{pinDouble: &pinDouble{}}
	pins.onPin = func(ctx context.Context) {
		pinnedInsideCreate = !tenants.returned
		rec, err := pending.Get(ctx, "acme")
		recordAtPin = err == nil && rec != nil
	}
	users := &fakeUsers{}

	result, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationVolume,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		PendingAdminSigner: csrKeySigner{}, Binder: &fakeBinder{},
		PendingAdmins: pending, BarrierAnchors: pins,
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	if err != nil {
		t.Fatalf("ProvisionTenant: %v", err)
	}
	if !result.AdminAwaitsBarrierInit {
		t.Fatal("AdminAwaitsBarrierInit = false, want the pending-admin path")
	}
	if !pinnedInsideCreate {
		t.Error("the first admin was pinned after CreateTenant returned, want inside the create")
	}
	if !recordAtPin {
		t.Error("no pending admin record when the pin was written")
	}
	if got := pins.pins[clusterseal.TenantBarrier("acme")]; got != result.AdminCertThumbprint {
		t.Errorf("pin = %q, want %q", got, result.AdminCertThumbprint)
	}
	if len(users.createCalls) != 0 {
		t.Errorf("user creates = %d, want 0 (the account waits for the barrier)", len(users.createCalls))
	}
}

func TestProvisionTenant_ExistingTenantConverges(t *testing.T) {
	ctx := context.Background()
	tenants := newWatchedTenants(t)
	createdInsideCreate := false
	users := &hookedUsers{fakeUsers: &fakeUsers{}, onCreate: func(context.Context) {
		createdInsideCreate = !tenants.returned
	}}
	roles := &fakeRoles{}
	signer := &fakeSigner{cert: realCertPEM(t)}
	cfg := TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}
	deps := Dependencies{
		Tenants: tenants, Users: users, Roles: roles,
		Signer: signer, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	}

	if _, err := ProvisionTenant(ctx, cfg, deps); err != nil {
		t.Fatalf("first ProvisionTenant: %v", err)
	}
	if !createdInsideCreate {
		t.Fatal("the fresh create did not bind its admin inside the create")
	}

	// The re-run finds the tenant and its admin, and converges.
	// A fresh role double reports every built-in role as already there,
	// as TestProvisionTenant_IdempotentReRun's does.
	deps.Roles = &fakeRoles{existsByName: map[string]bool{
		role.RoleNameSO: true, role.RoleNameAdmin: true, role.RoleNameOperator: true,
		role.RoleNameUser: true, role.RoleNameAuditor: true,
	}}
	users.exists = true
	signs := signer.called.Load()
	result, err := ProvisionTenant(ctx, cfg, deps)
	if err != nil {
		t.Fatalf("re-run ProvisionTenant: %v", err)
	}
	if signer.called.Load() != signs || result.AdminCertPEM != nil {
		t.Error("the re-run signed a new certificate, want no rotation")
	}
	if _, err := tenants.GetTenant(ctx, "acme"); err != nil {
		t.Errorf("GetTenant after the re-run: %v", err)
	}

	// An exclusive provisioning of the same id is refused and undoes nothing.
	exclusive := cfg
	exclusive.Exclusive = true
	_, err = ProvisionTenant(ctx, exclusive, deps)
	var recErr *TenantRecordCreationError
	if !errors.As(err, &recErr) || !errors.Is(err, tenant.ErrTenantAlreadyExists) {
		t.Errorf("exclusive re-run = %v, want *TenantRecordCreationError wrapping ErrTenantAlreadyExists", err)
	}
	if _, err := tenants.GetTenant(ctx, "acme"); err != nil {
		t.Errorf("GetTenant after the refused exclusive run: %v", err)
	}
}

// binderIgnoringTenants commits the record and never runs the binder its
// caller passed: a Dependencies.Tenants that does not honour
// tenant.WithFirstAdmin.
type binderIgnoringTenants struct {
	*watchedTenants
}

func (b *binderIgnoringTenants) CreateTenant(ctx context.Context, id, name string, isolation tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	return b.watchedTenants.CreateTenant(ctx, id, name, isolation, tenanttest.FirstAdmin())
}

// TestProvisionTenant_TenantsIgnoringBinderRefusedAndUndone proves there is
// no path that binds the admin after the create: a Tenants that commits the
// record without running the binder is refused, and the record is undone.
func TestProvisionTenant_TenantsIgnoringBinderRefusedAndUndone(t *testing.T) {
	ctx := context.Background()
	tenants := &binderIgnoringTenants{watchedTenants: newWatchedTenants(t)}
	users := &fakeUsers{}

	_, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	var undone *ProvisioningUndoneError
	if !errors.As(err, &undone) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError", err)
	}
	var seam *MissingProvisioningSeamError
	if !errors.As(err, &seam) {
		t.Errorf("ProvisionTenant = %v, want it to wrap *MissingProvisioningSeamError", err)
	}
	if len(undone.UndoFailures) != 0 {
		t.Errorf("UndoFailures = %v, want none", undone.UndoFailures)
	}
	if len(users.createCalls) != 0 {
		t.Errorf("users created = %d, want none: the admin is never bound after the create", len(users.createCalls))
	}
	if _, err := tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Errorf("GetTenant after the refused provisioning = %v, want ErrTenantNotFound", err)
	}
}

// cancellingBinderIgnoringTenants cancels the caller's request once the
// record commits, as a request that times out after the write would, and
// records the context ProvisionTenant undoes the record on.
type cancellingBinderIgnoringTenants struct {
	*binderIgnoringTenants
	cancel     context.CancelFunc
	undos      int
	undoCtxErr error
}

func (c *cancellingBinderIgnoringTenants) CreateTenant(ctx context.Context, id, name string, isolation tenant.IsolationType, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	info, err := c.binderIgnoringTenants.CreateTenant(ctx, id, name, isolation, opts...)
	c.cancel()
	return info, err
}

func (c *cancellingBinderIgnoringTenants) UndoCreateTenant(ctx context.Context, id string) error {
	c.undos++
	c.undoCtxErr = ctx.Err()
	return c.binderIgnoringTenants.UndoCreateTenant(ctx, id)
}

// TestProvisionTenant_CancelledRequestUndoesUnboundRecordOnLiveContext:
// the record a Dependencies.Tenants committed without the binder is undone
// on undoContext, not on the caller's cancelled context. It fails when the
// record undo uses the caller's context.
func TestProvisionTenant_CancelledRequestUndoesUnboundRecordOnLiveContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tenants := &cancellingBinderIgnoringTenants{
		binderIgnoringTenants: &binderIgnoringTenants{watchedTenants: newWatchedTenants(t)},
		cancel:                cancel,
	}

	_, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: &fakeUsers{}, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	if ctx.Err() == nil {
		t.Fatal("the caller's context is live after the create; the test does not exercise a cancelled request")
	}
	var undone *ProvisioningUndoneError
	if !errors.As(err, &undone) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError", err)
	}
	if len(undone.UndoFailures) != 0 {
		t.Errorf("UndoFailures = %v, want none", undone.UndoFailures)
	}
	if tenants.undos != 1 || tenants.undoCtxErr != nil {
		t.Errorf("record undos = %d on a context with err %v; want 1 on a live context", tenants.undos, tenants.undoCtxErr)
	}
	if _, err := tenants.GetTenant(context.Background(), "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Errorf("GetTenant after the cancelled provisioning = %v, want ErrTenantNotFound", err)
	}
}

func TestProvisionTenant_BeforeActivateRunsAfterAdminWhileProvisioning(t *testing.T) {
	ctx := context.Background()
	tenants := newWatchedTenants(t)
	binder := &fakeBinder{}
	var calls, bindsAtHook int
	var statusAtHook tenant.Status

	result, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
		BeforeActivate: func(ctx context.Context, info *tenant.TenantInfo) error {
			calls++
			bindsAtHook = binder.calls
			got, err := tenants.GetTenant(ctx, "acme")
			if err != nil {
				t.Errorf("GetTenant inside BeforeActivate: %v", err)
				return nil
			}
			statusAtHook = got.Status
			return nil
		},
	}, Dependencies{
		Tenants: tenants, Users: &fakeUsers{}, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: binder,
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	if err != nil {
		t.Fatalf("ProvisionTenant: %v", err)
	}
	if calls != 1 {
		t.Errorf("BeforeActivate calls = %d, want 1", calls)
	}
	if bindsAtHook != 1 {
		t.Errorf("certificate binds when BeforeActivate ran = %d, want the admin bound first", bindsAtHook)
	}
	if statusAtHook != tenant.StatusProvisioning {
		t.Errorf("tenant status inside BeforeActivate = %q, want %q", statusAtHook, tenant.StatusProvisioning)
	}
	if result.AdminUserID == 0 {
		t.Error("AdminUserID = 0, want the bound admin")
	}
	got, err := tenants.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant after provisioning: %v", err)
	}
	if got.Status != tenant.StatusActive {
		t.Errorf("tenant status after provisioning = %q, want %q", got.Status, tenant.StatusActive)
	}
}

func TestProvisionTenant_BeforeActivateErrorUndoesAdminAndCreate(t *testing.T) {
	ctx := context.Background()
	tenants := newWatchedTenants(t)
	hookRefused := errors.New("before-activate refused")
	var deletes, recordAtDelete int
	users := &hookedUsers{fakeUsers: &fakeUsers{}, onDelete: func(ctx context.Context) {
		deletes++
		if _, err := tenants.GetTenant(ctx, "acme"); err == nil {
			recordAtDelete++
		}
	}}

	_, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
		BeforeActivate: func(context.Context, *tenant.TenantInfo) error {
			return hookRefused
		},
	}, Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	var undone *ProvisioningUndoneError
	if !errors.As(err, &undone) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError", err)
	}
	if !errors.Is(err, hookRefused) {
		t.Errorf("ProvisionTenant = %v, want it to wrap the BeforeActivate error", err)
	}
	if len(undone.UndoFailures) != 0 {
		t.Errorf("UndoFailures = %v, want none", undone.UndoFailures)
	}
	if deletes != 1 || recordAtDelete != 1 {
		t.Errorf("admin deletes = %d (record present at %d); want 1, before the record is undone", deletes, recordAtDelete)
	}
	if _, err := tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Errorf("GetTenant after the failed provisioning = %v, want ErrTenantNotFound", err)
	}
}

// embeddingTenants is an adapter that embeds the servicer interface, so no
// other method of the service below it is visible.
type embeddingTenants struct{ tenant.TenantServicer }

// A create with a provision fence that fails keeps everything: the first
// admin that was bound, its role and pin, and the tenant record. The create
// decides it, so an adapter around the tenant service changes nothing.
func TestProvisionTenant_FencedCreateFailureUndoesNothing(t *testing.T) {
	for name, adapt := range map[string]func(tenant.TenantServicer) firstboot.TenantCreator{
		"service": func(svc tenant.TenantServicer) firstboot.TenantCreator { return svc },
		"adapter": func(svc tenant.TenantServicer) firstboot.TenantCreator { return embeddingTenants{svc} },
	} {
		t.Run(name, func(t *testing.T) { testFencedCreateFailure(t, adapt) })
	}
}

func testFencedCreateFailure(t *testing.T, adapt func(tenant.TenantServicer) firstboot.TenantCreator) {
	ctx := context.Background()
	hookRefused := errors.New("before-activate refused")
	store := kvstoretest.NewGuardedMemoryStore()
	svc, err := tenant.NewKVTenantService(store, discardLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	contents := func() map[string]string {
		all := map[string]string{}
		if err := store.Scan(ctx, "", func(key string, value []byte) error {
			all[key] = string(value)
			return nil
		}); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		return all
	}
	provision := func(id string, opts ...tenant.CreateTenantOption) (deletes int, before map[string]string, undone *ProvisioningUndoneError) {
		users := &hookedUsers{fakeUsers: &fakeUsers{}, onDelete: func(context.Context) { deletes++ }}
		reqCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		_, err := ProvisionTenant(reqCtx, TenantProvisionConfig{AdminUsername: "admin",
			TenantID:      id,
			Isolation:     tenant.IsolationPrefix,
			AdminCSRPEM:   validAdminCSR(t),
			CreateOptions: opts,
			BeforeActivate: func(context.Context, *tenant.TenantInfo) error {
				before = contents()
				// The request ending is no reason to miss the fence.
				cancel()
				return hookRefused
			},
		}, Dependencies{
			Tenants: adapt(svc), Users: users, Roles: &fakeRoles{},
			Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
			Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
		})
		if !errors.As(err, &undone) || !errors.Is(err, hookRefused) {
			t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError wrapping the BeforeActivate error", err)
		}
		return deletes, before, undone
	}

	deletes, before, undone := provision("acme", tenant.WithProvisionFence())
	if deletes != 0 {
		t.Errorf("admin deletes = %d, want 0", deletes)
	}
	if len(undone.UndoFailures) != 2 {
		t.Fatalf("UndoFailures = %v, want the refusal of each undo", undone.UndoFailures)
	}
	for _, failure := range undone.UndoFailures {
		var refused *tenant.ProvisionCleanupRefusedError
		if !errors.As(failure, &refused) || refused.TenantID != "acme" {
			t.Errorf("undo failure = %v, want *tenant.ProvisionCleanupRefusedError of acme", failure)
		}
	}
	if after := contents(); !maps.Equal(before, after) {
		t.Errorf("the failed provisioning changed the store:\nbefore %v\nafter  %v", before, after)
	}
	info, err := svc.GetTenant(ctx, "acme")
	if err != nil || info.Status != tenant.StatusProvisioning {
		t.Errorf("GetTenant = %+v, %v; want the tenant still provisioning", info, err)
	}

	// Without a fence the same service undoes the admin and the record.
	deletes, _, undone = provision("beta")
	if deletes != 1 || len(undone.UndoFailures) != 0 {
		t.Errorf("without a fence: admin deletes = %d, UndoFailures = %v; want 1 and none", deletes, undone.UndoFailures)
	}
	if _, err := svc.GetTenant(ctx, "beta"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Errorf("GetTenant after the undone create = %v, want ErrTenantNotFound", err)
	}
}

// The first admin goes with a create that is undone because its tenant could
// not be activated, as it does with one whose binder failed.
func TestProvisionTenant_ActivationFailureUndoesAdmin(t *testing.T) {
	ctx := context.Background()
	store := kvstore.NewMemoryKVStore()
	svc, err := tenant.NewKVTenantService(store, discardLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	users := &fakeUsers{}
	_, err = ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
		BeforeActivate: func(ctx context.Context, _ *tenant.TenantInfo) error {
			return store.Delete(ctx, tenant.MetadataKey("acme"))
		},
	}, Dependencies{
		Tenants: svc, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	var undone *ProvisioningUndoneError
	var activation *tenant.TenantActivationError
	if !errors.As(err, &undone) || !errors.As(err, &activation) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError wrapping *tenant.TenantActivationError", err)
	}
	if len(users.createCalls) != 1 || len(users.deleteCalls) != 1 {
		t.Errorf("admin creates = %d, deletes = %d; want 1 and 1", len(users.createCalls), len(users.deleteCalls))
	}
}

func TestProvisionTenant_RefusalMessagesNameTheirSubject(t *testing.T) {
	undoFailed := errors.New("undo refused")
	cases := []struct {
		err  error
		want []string
	}{
		{&AdminUsernameRequiredError{TenantID: "acme"}, []string{`"acme"`, "first admin"}},
		{&InvalidAdminUsernameError{Username: "bad name"}, []string{`"bad name"`, "not valid"}},
		{&AdminCompletionDeferredError{TenantID: "acme"}, []string{"acme", "deferred"}},
		{&PendingAdminAccountConflictError{TenantID: "acme", Username: "admin"}, []string{"acme", "admin", role.RoleNameAdmin}},
		{&PendingAdminAccountConflictError{TenantID: "acme", Username: "so", Role: role.RoleNameSO}, []string{"acme", "so", role.RoleNameSO}},
		{&ProvisioningUndoneError{TenantID: "acme", Cause: errors.New("bind failed"), UndoFailures: []error{undoFailed}},
			[]string{"acme", "bind failed", "undo refused"}},
	}
	for _, tc := range cases {
		msg := tc.err.Error()
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%T.Error() = %q, want it to contain %q", tc.err, msg, w)
			}
		}
	}
}

// undoLessBinderIgnoringTenants commits the record without running the
// first-admin binder and has no UndoCreateTenant.
type undoLessBinderIgnoringTenants struct {
	svc tenant.TenantServicer
}

func (u undoLessBinderIgnoringTenants) CreateTenant(ctx context.Context, id, name string, isolation tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	return u.svc.CreateTenant(ctx, id, name, isolation, tenanttest.FirstAdmin())
}

func TestProvisionTenant_TenantsIgnoringBinderWithoutUndoReportsUndoFailure(t *testing.T) {
	ctx := context.Background()
	tenants := undoLessBinderIgnoringTenants{svc: newWatchedTenants(t).TenantServicer}

	_, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: &fakeUsers{}, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})
	var undone *ProvisioningUndoneError
	if !errors.As(err, &undone) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError", err)
	}
	if len(undone.UndoFailures) != 1 {
		t.Fatalf("UndoFailures = %v, want the record's undo reported as failed", undone.UndoFailures)
	}
	var step *UndoStepError
	if !errors.As(undone.UndoFailures[0], &step) || step.Step != "undo tenant create" {
		t.Errorf("UndoFailures[0] = %v, want the tenant create's undo step", undone.UndoFailures[0])
	}
	var seam *MissingProvisioningSeamError
	if !errors.As(undone.UndoFailures[0], &seam) {
		t.Errorf("UndoFailures[0] = %v, want it to wrap *MissingProvisioningSeamError", undone.UndoFailures[0])
	}
}
