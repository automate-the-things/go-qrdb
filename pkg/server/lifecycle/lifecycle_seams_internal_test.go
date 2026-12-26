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

package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The refusal types name their cause and the thing refused.
func TestLifecycleErrors_Messages(t *testing.T) {
	cause := errors.New("cause")
	cases := []struct {
		err  error
		want string
	}{
		{&BackupDestinationError{Err: cause}, "lifecycle: backup destination: cause"},
		{&BackupDestinationError{Provider: "s3", Err: cause}, "lifecycle: backup destination s3: cause"},
		{&UnsupportedLocalBackendError{Backend: "tape"}, `lifecycle: unsupported local storage backend "tape"`},
		{&ObjstoreInstanceError{Path: "/d/QRDB-OBJSTORE-INSTANCE", Err: cause}, "lifecycle: objstore database store instance marker /d/QRDB-OBJSTORE-INSTANCE: cause"},
		{&IsolationFloorUnconfirmedError{Want: "strict", Cause: cause}, `cluster isolation floor "strict" not confirmed (stored floor: unset): cause`},
		{&ObjstoreTenantKeyError{TenantID: "acme", Name: "orders", Err: cause}, `lifecycle: objstore database "orders" of tenant "acme": cannot resolve the tenant's at-rest key (fails closed): cause`},
	}
	for _, tc := range cases {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("%T.Error() = %q, want %q", tc.err, got, tc.want)
		}
	}
}

func TestObjstoreLSMStorage_NodeStoreBackend(t *testing.T) {
	if got := (&objstoreLSMStorage{}).NodeStoreBackend(); got != database.BackendObjstore {
		t.Fatalf("NodeStoreBackend = %q, want %q", got, database.BackendObjstore)
	}
}

func TestNode_CompletePendingTenantAdminOnce(t *testing.T) {
	if err := (&Node{}).CompletePendingTenantAdminOnce(context.Background(), "acme"); err != nil {
		t.Fatalf("no completion hook: %v, want nil", err)
	}
	var gotTenant string
	var gotMode tenant.AdminCompletion
	n := &Node{adminCompletion: func(_ context.Context, tenantID string, mode tenant.AdminCompletion) error {
		gotTenant, gotMode = tenantID, mode
		return tenant.ErrTenantAdminPending
	}}
	if err := n.CompletePendingTenantAdminOnce(context.Background(), "acme"); !errors.Is(err, tenant.ErrTenantAdminPending) {
		t.Fatalf("CompletePendingTenantAdminOnce = %v, want the hook's error", err)
	}
	if gotTenant != "acme" || gotMode != tenant.AdminCompletionOnce {
		t.Fatalf("hook called with (%q, %v), want (acme, AdminCompletionOnce)", gotTenant, gotMode)
	}
}

// A node with no tenant onboarding has no SO PIN seam, and attaching one
// is a no-op.
func TestNode_SOPINsWithoutOnboarding(t *testing.T) {
	n := &Node{}
	n.AttachSOPINs(nil)
	if got := n.SOPINs(); got != nil {
		t.Fatalf("SOPINs = %v, want nil", got)
	}
}

// stubSOPINs is a firstboot.SOPINSetter that commits nothing; the test
// compares it by identity.
type stubSOPINs struct{ id int }

func (*stubSOPINs) SetSOPIN(context.Context, string, *secure.Secret) error { return nil }

// With tenant onboarding, the SO PIN seam attached is the one returned.
func TestNode_SOPINsWithOnboarding(t *testing.T) {
	n := &Node{onboarding: &service.TenantOnboardingService{}}
	if got := n.SOPINs(); got != nil {
		t.Fatalf("SOPINs before attach = %v, want nil", got)
	}
	pins := &stubSOPINs{id: 1}
	n.AttachSOPINs(pins)
	if got := n.SOPINs(); got != pins {
		t.Fatalf("SOPINs = %v, want the attached seam", got)
	}
}

// A gated host over one that admits no replicas itself admits every
// replica, as the bare host does.
func TestGatedAdminHost_AdmitReplicaWithoutAdmitter(t *testing.T) {
	h := &gatedAdminHost{AdminHost: struct{ service.AdminHost }{}}
	if err := h.AdmitReplica(7, "10.0.0.1:7000"); err != nil {
		t.Fatalf("AdmitReplica = %v, want nil", err)
	}
}

func TestBarrierInit_NowWithoutClockIsReal(t *testing.T) {
	if (&BarrierInit{}).now().IsZero() {
		t.Fatal("now() without a clock is zero, want the real time")
	}
}

func TestInfraClock(t *testing.T) {
	if infraClock(Infra{}) == nil {
		t.Fatal("infraClock without a clock = nil, want the real clock")
	}
	c := clock.Real()
	if got := infraClock(Infra{Clock: c}); got != c {
		t.Fatalf("infraClock = %v, want the configured clock", got)
	}
}

// An unproven backend keeps the credential store off the data plane only
// when a proven one would have put it there; without at-rest encryption it
// would not have.
func TestCredentialStoreKeptOnUnprovenDataPlane(t *testing.T) {
	cases := []struct {
		name  string
		infra Infra
	}{
		{"proven backend", Infra{Backend: database.BackendPebble, SealBarrier: &seal.StorageBarrier{}}},
		{"no seal barrier", Infra{Backend: database.BackendPebble, StoreBackendUnproven: true}},
		{"unproven, no encryption", Infra{Backend: database.BackendPebble, StoreBackendUnproven: true, SealBarrier: &seal.StorageBarrier{}}},
	}
	for _, tc := range cases {
		if credentialStoreKeptOnUnprovenDataPlane(tc.infra) {
			t.Errorf("%s: kept = true, want false", tc.name)
		}
	}
}
