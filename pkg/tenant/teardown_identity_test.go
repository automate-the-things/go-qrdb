package tenant

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var errReleaseFault = errors.New("injected identity release fault")

// faultingAtomicStore fails CompareAndDelete while fail is set, so the
// identity removal itself sees a store failure.
type faultingAtomicStore struct {
	kvstore.AtomicKVStore
	fail bool
}

func (f *faultingAtomicStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if f.fail {
		return false, errReleaseFault
	}
	return f.AtomicKVStore.CompareAndDelete(ctx, key, expected)
}

type recordingAuditor struct {
	calls []IdentityRelease
	ids   []string
}

func (r *recordingAuditor) AuditTenantDeleted(_ context.Context, tenantID string, removed IdentityRelease) {
	r.ids = append(r.ids, tenantID)
	r.calls = append(r.calls, removed)
}

type identityTeardownService interface {
	TenantServicer
	IdentityTeardownWiring
}

// identityTeardownModes covers both tenant services: the no-seal KV
// service a standalone node runs, and the barrier-backed service a raft
// cluster runs (ruling 1350).
func identityTeardownModes(t *testing.T) map[string]func(t *testing.T) identityTeardownService {
	t.Helper()
	return map[string]func(t *testing.T) identityTeardownService{
		"standalone": func(t *testing.T) identityTeardownService {
			svc, err := NewKVTenantService(kvstore.NewMemoryKVStore(), slog.Default())
			if err != nil {
				t.Fatalf("NewKVTenantService: %v", err)
			}
			wired, ok := svc.(identityTeardownService)
			if !ok {
				t.Fatalf("kv tenant service does not take identity teardown wiring")
			}
			return wired
		},
		"raft": func(t *testing.T) identityTeardownService {
			svc, _ := newRaftService(t)
			return svc
		},
	}
}

func newFaultableIdentityIndex(t *testing.T) (IdentityIndex, *faultingAtomicStore) {
	t.Helper()
	backing, err := kvstore.NewNamespacedKVStore(
		kvstore.NewMemoryKVStore(), IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	atomicBacking, ok := any(backing).(kvstore.AtomicKVStore)
	if !ok {
		t.Fatalf("namespaced store is not atomic")
	}
	store := &faultingAtomicStore{AtomicKVStore: atomicBacking}
	index, err := NewIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	return index, store
}

type seededIdentity struct {
	kind IdentityKind
	id   string
}

var deletedTenantIdentities = []seededIdentity{
	{IdentityUser, "1101"}, {IdentityUser, "1102"},
	{IdentityRole, "2101"}, {IdentityRole, "2102"},
}

func seedTenantWithIdentities(t *testing.T, ctx context.Context, svc TenantServicer, index IdentityIndex) {
	t.Helper()
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix); err != nil {
		t.Fatalf("CreateTenant acme: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "other", "Other", IsolationPrefix); err != nil {
		t.Fatalf("CreateTenant other: %v", err)
	}
	for _, s := range deletedTenantIdentities {
		if _, err := index.Record(ctx, s.kind, s.id, "acme"); err != nil {
			t.Fatalf("Record %s/%s: %v", s.kind, s.id, err)
		}
	}
	if _, err := index.Record(ctx, IdentityUser, "1301", "other"); err != nil {
		t.Fatalf("Record other user: %v", err)
	}
	if _, err := index.Record(ctx, IdentityRole, "2301", "other"); err != nil {
		t.Fatalf("Record other role: %v", err)
	}
}

func assertNoIdentityOf(t *testing.T, ctx context.Context, index IdentityIndex) {
	t.Helper()
	for _, s := range deletedTenantIdentities {
		if claim, held, err := index.Lookup(ctx, s.kind, s.id); err != nil || held {
			t.Fatalf("%s %s after delete: claim=%+v held=%v err=%v, want no claim", s.kind, s.id, claim, held, err)
		}
		// A by-id read from the system admin no longer routes to the
		// deleted tenant.
		owner, err := OwningTenant(ctx, index, s.kind, s.id, "read")
		if err != nil {
			t.Fatalf("OwningTenant %s %s: %v", s.kind, s.id, err)
		}
		if owner == "acme" {
			t.Fatalf("%s %s still routes to the deleted tenant", s.kind, s.id)
		}
	}
	for _, s := range []seededIdentity{{IdentityUser, "1301"}, {IdentityRole, "2301"}} {
		claim, held, err := index.Lookup(ctx, s.kind, s.id)
		if err != nil || !held || tenantFromClaimToken(claim.Token) != "other" {
			t.Fatalf("other tenant's %s %s: claim=%+v held=%v err=%v, want kept", s.kind, s.id, claim, held, err)
		}
	}
}

func TestDeleteTenant_RemovesTheTenantsIdentities(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			svc := build(t)
			index, _ := newFaultableIdentityIndex(t)
			auditor := &recordingAuditor{}
			svc.SetIdentityReleaser(index.(IdentityReleaser))
			svc.SetTeardownAuditor(auditor)
			seedTenantWithIdentities(t, ctx, svc, index)

			if err := svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}
			assertNoIdentityOf(t, ctx, index)
			if len(auditor.calls) != 1 || auditor.ids[0] != "acme" {
				t.Fatalf("audit calls = %v for %v, want one for acme", auditor.calls, auditor.ids)
			}
			if got := auditor.calls[0]; got.Users != 2 || got.Roles != 2 {
				t.Fatalf("audit removed = %+v, want 2 users and 2 roles", got)
			}

			// A deleted id is never reused; a new tenant of the same name
			// inherits none of them.
			if _, err := svc.CreateTenant(ctx, "acme-2", "Acme", IsolationPrefix); err != nil {
				t.Fatalf("re-CreateTenant: %v", err)
			}
			assertNoIdentityOf(t, ctx, index)
		})
	}
}

func TestDeleteTenant_IdentityRemovalFailsClosedAndReissueCompletes(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			svc := build(t)
			index, store := newFaultableIdentityIndex(t)
			auditor := &recordingAuditor{}
			svc.SetIdentityReleaser(index.(IdentityReleaser))
			svc.SetTeardownAuditor(auditor)
			seedTenantWithIdentities(t, ctx, svc, index)

			store.fail = true
			err := svc.DeleteTenant(ctx, "acme")
			var te *TeardownError
			if !errors.As(err, &te) || te.TenantID != "acme" {
				t.Fatalf("DeleteTenant with a failing removal = %v, want *TeardownError", err)
			}
			var re *IdentityReleaseError
			if !errors.As(err, &re) || !errors.Is(err, errReleaseFault) {
				t.Fatalf("DeleteTenant error %v does not carry the release failure", err)
			}
			if len(auditor.calls) != 0 {
				t.Fatalf("an incomplete delete was audited: %v", auditor.calls)
			}
			if _, held, _ := index.Lookup(ctx, IdentityUser, "1101"); !held {
				t.Fatalf("a failed removal released a claim")
			}

			store.fail = false
			if err := svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("re-issued DeleteTenant: %v", err)
			}
			assertNoIdentityOf(t, ctx, index)
			if len(auditor.calls) != 1 || auditor.calls[0].Users != 2 || auditor.calls[0].Roles != 2 {
				t.Fatalf("audit after re-issue = %v, want one with 2 users and 2 roles", auditor.calls)
			}
		})
	}
}

func TestReleaseTenantIdentities_SystemAndEmptyAreNoops(t *testing.T) {
	ctx := context.Background()
	index, _ := newFaultableIdentityIndex(t)
	releaser := index.(IdentityReleaser)
	if _, err := index.Record(ctx, IdentityUser, "1", tenantid.System); err != nil {
		t.Fatalf("Record: %v", err)
	}
	for _, id := range []string{"", tenantid.System} {
		removed, err := releaser.ReleaseTenantIdentities(ctx, id)
		if err != nil || removed != (IdentityRelease{}) {
			t.Fatalf("release %q = %+v, %v; want nothing", id, removed, err)
		}
	}
	if _, held, _ := index.Lookup(ctx, IdentityUser, "1"); !held {
		t.Fatalf("system claim released")
	}
}

func TestNewTeardownAuditor_NilSinkIsNoAuditor(t *testing.T) {
	if NewTeardownAuditor(nil) != nil {
		t.Fatalf("nil sink must give no auditor")
	}
}
