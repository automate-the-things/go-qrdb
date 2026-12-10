package bootstrap

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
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
	// A barrier tenant (the default type) needs the seal subsystem: the
	// service is a real one over a real, initialized system barrier.
	svc, _ := tenanttest.Service(t)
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
		Isolation:   tenant.IsolationBarrier,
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

// hookedPending is a real pending-admin store with a hook on each delete,
// and a delete that fails with deleteErr when it is set.
type hookedPending struct {
	*tenantadmin.KVStore
	onDelete  func(ctx context.Context)
	deleteErr error
}

func (h *hookedPending) Delete(ctx context.Context, tenantID string, read *tenantadmin.Pending) (bool, error) {
	if h.onDelete != nil {
		h.onDelete(ctx)
	}
	if h.deleteErr != nil {
		return false, h.deleteErr
	}
	return h.KVStore.Delete(ctx, tenantID, read)
}

func TestProvisionTenant_NonExclusiveFreshCreateUndoneOnAdminFailure(t *testing.T) {
	ctx := context.Background()
	tenants := newWatchedTenants(t)
	pinRefused := errors.New("pin refused")
	var deletes, recordAtDelete int
	pending := &hookedPending{KVStore: tenantadmin.NewKVStore(kvstore.NewMemoryKVStore()), onDelete: func(ctx context.Context) {
		deletes++
		if _, err := tenants.GetTenant(ctx, "acme"); err == nil {
			recordAtDelete++
		}
	}}

	_, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationBarrier,
		AdminCSRPEM: validAdminCSR(t),
	}, withPendingAdmins(Dependencies{
		Tenants: tenants, Users: &fakeUsers{}, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		PendingAdmins: pending, BarrierAnchors: &pinDouble{err: pinRefused},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	}))
	var undone *ProvisioningUndoneError
	if !errors.As(err, &undone) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError", err)
	}
	if !errors.Is(err, pinRefused) {
		t.Errorf("ProvisionTenant = %v, want it to wrap the pin failure", err)
	}
	if len(undone.UndoFailures) != 0 {
		t.Errorf("UndoFailures = %v, want none", undone.UndoFailures)
	}
	if deletes != 1 || recordAtDelete != 1 {
		t.Errorf("pending admin deletes = %d (record present at %d); want 1, before the record is undone", deletes, recordAtDelete)
	}
	if rec, _ := pending.Get(ctx, "acme"); rec != nil {
		t.Error("the pending admin outlived the failed provisioning")
	}
	if _, err := tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Errorf("GetTenant after the failed provisioning = %v, want ErrTenantNotFound", err)
	}
}

// cancellingPins cancels the caller's request and then refuses the pin:
// the admin step fails after the request is gone.
type cancellingPins struct {
	cancel context.CancelFunc
	err    error
}

func (p *cancellingPins) PinFirstAdmin(context.Context, clusterseal.Barrier, string) error {
	p.cancel()
	return p.err
}

func TestProvisionTenant_CancelledRequestUndoesCredentialsAndRecord(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tenants := newWatchedTenants(t)
	pinRefused := errors.New("pin refused")
	var deletes int
	var deleteCtxErr error
	pending := &hookedPending{KVStore: tenantadmin.NewKVStore(kvstore.NewMemoryKVStore()), onDelete: func(ctx context.Context) {
		deletes++
		deleteCtxErr = ctx.Err()
	}}

	_, err := ProvisionTenant(ctx, TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationBarrier,
		AdminCSRPEM: validAdminCSR(t),
	}, withPendingAdmins(Dependencies{
		Tenants: tenants, Users: &fakeUsers{}, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		PendingAdmins: pending, BarrierAnchors: &cancellingPins{cancel: cancel, err: pinRefused},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	}))
	if ctx.Err() == nil {
		t.Fatal("the caller's context is live after the pin failed; the test does not exercise a cancelled request")
	}
	var undone *ProvisioningUndoneError
	if !errors.As(err, &undone) {
		t.Fatalf("ProvisionTenant = %v, want *ProvisioningUndoneError", err)
	}
	if len(undone.UndoFailures) != 0 {
		t.Errorf("UndoFailures = %v, want none", undone.UndoFailures)
	}
	if deletes != 1 || deleteCtxErr != nil {
		t.Errorf("pending admin deletes = %d on a context with err %v; want 1 on a live context", deletes, deleteCtxErr)
	}
	if _, err := tenants.GetTenant(context.Background(), "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Errorf("GetTenant after the cancelled provisioning = %v, want ErrTenantNotFound", err)
	}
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
		Isolation:   tenant.IsolationBarrier,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		PendingAdminSigner: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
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
	pinnedInsideCreate := false
	pins := &hookedPins{pinDouble: &pinDouble{}, onPin: func(context.Context) {
		pinnedInsideCreate = !tenants.returned
	}}
	users := &fakeUsers{}
	roles := &fakeRoles{}
	signer := &fakeSigner{cert: realCertPEM(t)}
	cfg := TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationBarrier,
		AdminCSRPEM: validAdminCSR(t),
	}
	deps := withPendingAdmins(Dependencies{
		Tenants: tenants, Users: users, Roles: roles,
		Signer: signer, Binder: &fakeBinder{}, BarrierAnchors: pins,
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	})

	if _, err := ProvisionTenant(ctx, cfg, deps); err != nil {
		t.Fatalf("first ProvisionTenant: %v", err)
	}
	if !pinnedInsideCreate {
		t.Fatal("the fresh create did not pin its admin inside the create")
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
		Isolation:   tenant.IsolationBarrier,
		AdminCSRPEM: validAdminCSR(t),
	}, withPendingAdmins(Dependencies{
		Tenants: tenants, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	}))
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
		Isolation:   tenant.IsolationBarrier,
		AdminCSRPEM: validAdminCSR(t),
	}, withPendingAdmins(Dependencies{
		Tenants: tenants, Users: &fakeUsers{}, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		Logger: discardLogger(), TrustDomain: onboardingTrustDomain,
	}))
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
