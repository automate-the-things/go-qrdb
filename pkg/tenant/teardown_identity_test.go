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

package tenant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var (
	errReleaseFault = errors.New("injected identity release fault")
	errAuditFault   = errors.New("injected audit sink fault")
)

// faultingAtomicStore fails CompareAndDelete while fail is set, after
// letting allow deletes through, so the identity removal sees a store
// failure at its start or partway.
type faultingAtomicStore struct {
	kvstore.AtomicKVStore
	fail  bool
	allow int
}

// HasGuardedBatch reports the wrapped store's answer: Record refuses a
// deletable tenant's claim on a store that does not report an atomic batch.
func (s *faultingAtomicStore) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(s.AtomicKVStore) }

// PutAllIfAllUnchanged forwards the guarded batch Record writes the claim and
// its per-tenant entry with (go-qrdb#1787).
func (s *faultingAtomicStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return forwardGuardedBatch(ctx, s.AtomicKVStore, guards, writes)
}

// PutAllIfUnchanged is PutAllIfAllUnchanged with one guard.
func (s *faultingAtomicStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return forwardGuardedBatch(ctx, s.AtomicKVStore, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (f *faultingAtomicStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if f.fail {
		if f.allow <= 0 {
			return false, errReleaseFault
		}
		f.allow--
	}
	return f.AtomicKVStore.CompareAndDelete(ctx, key, expected)
}

type recordingAuditor struct {
	calls []TenantDeletion
	fail  bool
}

func (r *recordingAuditor) AuditTenantDeleted(_ context.Context, d TenantDeletion, _ TrailLedger) ([]string, error) {
	if r.fail {
		return nil, errAuditFault
	}
	r.calls = append(r.calls, d)
	return nil, nil
}

// homeResolver gives each tenant its own IAM store, as the real resolver
// gives a prefix tenant its confined view and an isolated tenant its home
// store. When isolated, a tenant whose record is gone no longer resolves:
// its home store is destroyed with it.
type homeResolver struct {
	mu       sync.Mutex
	homes    map[string]kvstore.KVStore
	svc      TenantServicer
	isolated bool
	// sealed names tenants whose home is sealed on this node: Resolve
	// refuses them with ErrTenantSealed, as resolveHome does.
	sealed map[string]bool
}

func (r *homeResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	if r.isolated {
		if _, err := r.svc.GetTenant(ctx, tenantID); err != nil {
			return nil, ErrTenantSealed
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed[tenantID] {
		return nil, ErrTenantSealed
	}
	s, ok := r.homes[tenantID]
	if !ok {
		s = kvstore.NewMemoryKVStore()
		r.homes[tenantID] = s
	}
	return s, nil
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
		kvstoretest.NewGuardedMemoryStore(), IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	atomicBacking, ok := any(backing).(kvstore.AtomicKVStore)
	if !ok {
		t.Fatalf("namespaced store is not atomic")
	}
	store := &faultingAtomicStore{AtomicKVStore: atomicBacking}
	index, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	return index, store
}

type seededIdentity struct {
	kind IdentityKind
	id   string
}

var (
	deletedTenantIdentities = []seededIdentity{
		{IdentityUser, "1101"}, {IdentityUser, "1102"},
		{IdentityRole, "2101"}, {IdentityRole, "2102"},
	}
	// keptIdentities belong to "other" and to "acme2", whose id has the
	// deleted tenant's as a prefix.
	keptIdentities = map[string][]seededIdentity{
		"other": {{IdentityUser, "1301"}, {IdentityRole, "2301"}},
		"acme2": {{IdentityUser, "1401"}, {IdentityRole, "2401"}},
	}
)

type teardownFixture struct {
	svc      identityTeardownService
	index    IdentityIndex
	faults   *faultingAtomicStore
	auditor  *recordingAuditor
	resolver *homeResolver
}

// newTeardownFixture wires svc as lifecycle does and seeds acme, other
// and acme2 with user and role records in their own stores. claims says
// whether acme's identities also hold system index claims: a prefix
// tenant's do, an isolated tenant's never do.
func newTeardownFixture(t *testing.T, ctx context.Context, svc identityTeardownService, isolated, claims bool) *teardownFixture {
	t.Helper()
	f := &teardownFixture{svc: svc, auditor: &recordingAuditor{}}
	f.index, f.faults = newFaultableIdentityIndex(t)
	f.resolver = &homeResolver{homes: map[string]kvstore.KVStore{}, svc: svc, isolated: isolated}
	counter, err := NewIdentityCounter(f.resolver)
	if err != nil {
		t.Fatalf("NewIdentityCounter: %v", err)
	}
	svc.SetIdentityReleaser(f.index.(IdentityReleaser))
	svc.SetIdentityCounter(counter)
	svc.SetTeardownAuditor(f.auditor)

	seed := func(tenantID string, ids []seededIdentity, claim bool) {
		if _, err := svc.CreateTenant(ctx, tenantID, tenantID, IsolationPrefix, testFirstAdmin()); err != nil {
			t.Fatalf("CreateTenant %s: %v", tenantID, err)
		}
		home, err := f.resolver.Resolve(ctx, tenantID)
		if err != nil {
			t.Fatalf("Resolve %s: %v", tenantID, err)
		}
		for _, s := range ids {
			prefix := UserRecordPrefix
			if s.kind == IdentityRole {
				prefix = RoleRecordPrefix
			}
			if err := home.Put(ctx, prefix+s.id, []byte(`{}`)); err != nil {
				t.Fatalf("seed %s %s: %v", tenantID, s.id, err)
			}
			if claim {
				if _, err := f.index.Record(ctx, s.kind, s.id, tenantID); err != nil {
					t.Fatalf("Record %s/%s: %v", s.kind, s.id, err)
				}
			}
		}
	}
	seed("acme", deletedTenantIdentities, claims)
	for tenantID, ids := range keptIdentities {
		seed(tenantID, ids, true)
	}
	return f
}

func (f *teardownFixture) assertNoIdentityOfAcme(t *testing.T, ctx context.Context) {
	t.Helper()
	for _, s := range deletedTenantIdentities {
		if claim, held, err := f.index.Lookup(ctx, s.kind, s.id); err != nil || held {
			t.Fatalf("%s %s after delete: claim=%+v held=%v err=%v, want no claim", s.kind, s.id, claim, held, err)
		}
		// A by-id read from the system admin no longer routes to the
		// deleted tenant.
		owner, err := OwningTenant(ctx, f.index, s.kind, s.id, "read")
		if err != nil {
			t.Fatalf("OwningTenant %s %s: %v", s.kind, s.id, err)
		}
		if owner == "acme" {
			t.Fatalf("%s %s still routes to the deleted tenant", s.kind, s.id)
		}
	}
}

// assertKept checks every claim and record of other and acme2 survived.
func (f *teardownFixture) assertKept(t *testing.T, ctx context.Context) {
	t.Helper()
	for tenantID, ids := range keptIdentities {
		home, err := f.resolver.Resolve(ctx, tenantID)
		if err != nil {
			t.Fatalf("Resolve %s: %v", tenantID, err)
		}
		for _, s := range ids {
			claim, held, err := f.index.Lookup(ctx, s.kind, s.id)
			if err != nil || !held || claim.Tenant != tenantID {
				t.Fatalf("%s's %s %s: claim=%+v held=%v err=%v, want kept", tenantID, s.kind, s.id, claim, held, err)
			}
			prefix := UserRecordPrefix
			if s.kind == IdentityRole {
				prefix = RoleRecordPrefix
			}
			if v, err := home.Get(ctx, prefix+s.id); err != nil || v == nil {
				t.Fatalf("%s's %s record %s: %v, want readable", tenantID, s.kind, s.id, err)
			}
		}
	}
}

func (f *teardownFixture) assertOneAudit(t *testing.T, users, roles int, actor, actorTenant string) {
	t.Helper()
	if len(f.auditor.calls) != 1 {
		t.Fatalf("audit calls = %+v, want exactly one", f.auditor.calls)
	}
	got := f.auditor.calls[0]
	if got.DeletionID == "" {
		t.Fatalf("audit = %+v, want a deletion id", got)
	}
	got.DeletionID = ""
	want := TenantDeletion{TenantID: "acme", Actor: actor, ActorTenant: actorTenant, Users: users, Roles: roles}
	if got != want {
		t.Fatalf("audit = %+v, want %+v", got, want)
	}
}

func adminCtx() context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{Subject: "admin-7", TenantID: tenantid.System})
}

func TestDeleteTenant_RemovesTheTenantsIdentities(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)

			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}
			f.assertNoIdentityOfAcme(t, ctx)
			f.assertKept(t, ctx)
			f.assertOneAudit(t, 2, 2, "admin-7", tenantid.System)

			// A re-issued delete of the torn-down tenant audits nothing.
			_ = f.svc.DeleteTenant(ctx, "acme")
			if len(f.auditor.calls) != 1 {
				t.Fatalf("re-issued delete audited again: %+v", f.auditor.calls)
			}

			// A deleted id is never reused; a new tenant of the same name
			// inherits none of them.
			if _, err := f.svc.CreateTenant(ctx, "acme-x", "acme", IsolationPrefix, testFirstAdmin()); err != nil {
				t.Fatalf("re-CreateTenant: %v", err)
			}
			f.assertNoIdentityOfAcme(t, ctx)
			f.assertKept(t, ctx)
		})
	}
}

// An isolated tenant's users and roles live in its home store and hold no
// system index claims; the counts come from that store, taken before the
// fence destroys it (go-qrdb#1783, Codex round 1).
func TestDeleteTenant_IsolatedTenantAuditsItsTrueCounts(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), true, false)

			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}
			if _, err := f.resolver.Resolve(ctx, "acme"); err == nil {
				t.Fatalf("the deleted isolated tenant's home store still resolves")
			}
			f.assertKept(t, ctx)
			f.assertOneAudit(t, 2, 2, "admin-7", tenantid.System)
		})
	}
}

func TestDeleteTenant_IdentityRemovalFailsClosedAndReissueCompletes(t *testing.T) {
	for _, allow := range []int{0, 1, 3} {
		for mode, build := range identityTeardownModes(t) {
			t.Run(mode, func(t *testing.T) {
				ctx := adminCtx()
				f := newTeardownFixture(t, ctx, build(t), false, true)

				// The pass releases allow claims, then fails.
				f.faults.fail, f.faults.allow = true, allow
				err := f.svc.DeleteTenant(ctx, "acme")
				var te *TeardownError
				if !errors.As(err, &te) || te.TenantID != "acme" {
					t.Fatalf("DeleteTenant with a failing removal = %v, want *TeardownError", err)
				}
				var re *IdentityReleaseError
				if !errors.As(err, &re) || !errors.Is(err, errReleaseFault) {
					t.Fatalf("DeleteTenant error %v does not carry the release failure", err)
				}
				if len(f.auditor.calls) != 0 {
					t.Fatalf("an incomplete delete was audited: %+v", f.auditor.calls)
				}

				// Re-issued by another caller: it completes the teardown
				// and audits once, with the issuing actor and true counts.
				f.faults.fail = false
				other := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "admin-9", TenantID: tenantid.System})
				if err := f.svc.DeleteTenant(other, "acme"); err != nil {
					t.Fatalf("re-issued DeleteTenant: %v", err)
				}
				f.assertNoIdentityOfAcme(t, ctx)
				f.assertKept(t, ctx)
				f.assertOneAudit(t, 2, 2, "admin-7", tenantid.System)
			})
		}
	}
}

// A sink that refuses the event fails the delete without marking the
// record, so the re-issue writes it: the event is never lost.
func TestDeleteTenant_AuditSinkFailureIsReissuedNotLost(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)

			f.auditor.fail = true
			err := f.svc.DeleteTenant(ctx, "acme")
			var ae *TenantDeletedAuditError
			if !errors.As(err, &ae) || !errors.Is(err, errAuditFault) {
				t.Fatalf("DeleteTenant with a failing sink = %v, want *TenantDeletedAuditError", err)
			}
			f.auditor.fail = false
			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("re-issued DeleteTenant: %v", err)
			}
			f.assertOneAudit(t, 2, 2, "admin-7", tenantid.System)
		})
	}
}

var errSyncFault = errors.New("fsync: input/output error")

// syncFaultFileTrail is a ChainFileLogger trail whose append reaches the
// file and whose next failSyncs EmitOnce calls then report a failed fsync
// -- the line is readable, not durable. It counts its EmitOnce calls.
type syncFaultFileTrail struct {
	*audit.ChainFileLogger
	dir       string
	mu        sync.Mutex
	failSyncs int
	calls     int
}

func newSyncFaultFileTrail(t *testing.T, opts ...audit.ChainFileOption) *syncFaultFileTrail {
	t.Helper()
	dir := t.TempDir()
	l, err := audit.NewFileLogger(dir+"/audit.log", opts...)
	if err != nil {
		t.Fatalf("NewFileLogger: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return &syncFaultFileTrail{ChainFileLogger: l, dir: dir}
}

func (s *syncFaultFileTrail) EmitOnce(ctx context.Context, ev audit.AuditEvent, attr string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	appended, err := s.ChainFileLogger.EmitOnce(ctx, ev, attr)
	if err == nil && s.failSyncs > 0 {
		s.failSyncs--
		return false, &audit.WriteError{Backend: "file", Err: errSyncFault}
	}
	return appended, err
}

func (s *syncFaultFileTrail) emitOnceCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// deletedInRotationSet counts tenant_deleted events in every file of the
// trail's directory: the active file and its archives.
func (s *syncFaultFileTrail) deletedInRotationSet(t *testing.T) (n, files int) {
	t.Helper()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(s.dir, e.Name()))
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		files++
		for _, line := range bytes.Split(data, []byte("\n")) {
			var ev audit.AuditEvent
			if len(line) == 0 || json.Unmarshal(line, &ev) != nil {
				continue
			}
			if ev.Action == AuditActionTenantDeleted {
				n++
			}
		}
	}
	return n, files
}

// TestDeleteTenant_UnsyncedFileTrailIsNotDelivered: a tenant_deleted line
// whose fsync failed is readable but not durable, so a re-issued delete asks
// the trail (EmitOnce, which syncs) rather than counting a query hit as
// delivered (go-qrdb#1783).
func TestDeleteTenant_UnsyncedFileTrailIsNotDelivered(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)
			trail := newSyncFaultFileTrail(t)
			trail.failSyncs = 2
			f.svc.SetTeardownAuditor(NewTeardownAuditor(trail))

			if err := f.svc.DeleteTenant(ctx, "acme"); !errors.Is(err, errSyncFault) {
				t.Fatalf("DeleteTenant with fsync failing = %v, want the sync fault", err)
			}
			if err := f.svc.DeleteTenant(ctx, "acme"); !errors.Is(err, errSyncFault) {
				t.Fatalf("re-issued DeleteTenant with fsync still failing = %v, want the sync fault", err)
			}
			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("re-issued DeleteTenant once fsync recovers: %v", err)
			}
			calls := trail.emitOnceCalls()
			if calls != 3 {
				t.Fatalf("EmitOnce calls = %d, want one per pass", calls)
			}
			// Delivered and audited: a further delete does not ask the trail.
			_ = f.svc.DeleteTenant(ctx, "acme")
			if got := trail.emitOnceCalls(); got != calls {
				t.Fatalf("EmitOnce calls after delivery = %d, want %d (record audited)", got, calls)
			}
			if n, _ := trail.deletedInRotationSet(t); n != 1 {
				t.Fatalf("tenant_deleted lines = %d, want one", n)
			}
		})
	}
}

// TestDeleteTenant_AppendedEventRotatedBeforeRetryIsNotDuplicated: a pass
// whose append reached the file but whose delivery was not recorded leaves
// the event to be found by the retry, even after ordinary traffic rotated it
// into an archive (go-qrdb#1783).
func TestDeleteTenant_AppendedEventRotatedBeforeRetryIsNotDuplicated(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)
			trail := newSyncFaultFileTrail(t, audit.WithMaxBytes(512))
			trail.failSyncs = 1
			f.svc.SetTeardownAuditor(NewTeardownAuditor(trail))

			if err := f.svc.DeleteTenant(ctx, "acme"); !errors.Is(err, errSyncFault) {
				t.Fatalf("first DeleteTenant = %v, want the delivery fault", err)
			}
			for i := 0; i < 8; i++ {
				if err := trail.Emit(ctx, audit.AuditEvent{TenantID: "beta", Resource: "kv", Action: "put", Outcome: audit.OutcomeSuccess}); err != nil {
					t.Fatalf("Emit %d: %v", i, err)
				}
			}
			if _, files := trail.deletedInRotationSet(t); files < 2 {
				t.Fatalf("trail files = %d, want the event rotated into an archive", files)
			}
			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("re-issued DeleteTenant: %v", err)
			}
			if n, _ := trail.deletedInRotationSet(t); n != 1 {
				t.Fatalf("tenant_deleted events across the rotation set = %d, want one", n)
			}
		})
	}
}

// An undone create is torn down through the same path but is not a
// tenant_deleted.
func TestUndoCreateTenant_EmitsNoTenantDeleted(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)
			undoer, ok := f.svc.(CreateUndoer)
			if !ok {
				t.Fatalf("%s tenant service does not undo a create", mode)
			}
			f.svc.(interface{ SetTenantUndoGate(func() error) }).SetTenantUndoGate(func() error { return nil })
			if err := undoer.UndoCreateTenant(ctx, "acme"); err != nil {
				t.Fatalf("UndoCreateTenant: %v", err)
			}
			if len(f.auditor.calls) != 0 {
				t.Fatalf("an undone create was audited: %+v", f.auditor.calls)
			}
			f.assertKept(t, ctx)
		})
	}
}

func TestNewIdentityCounter_NilResolver(t *testing.T) {
	if _, err := NewIdentityCounter(nil); !errors.Is(err, ErrNilIdentityIndexResolver) {
		t.Fatalf("NewIdentityCounter(nil) = %v, want ErrNilIdentityIndexResolver", err)
	}
}

func TestRemoveTenantClaims_SystemAndEmptyAreNoops(t *testing.T) {
	ctx := context.Background()
	index, _ := newFaultableIdentityIndex(t)
	releaser := index.(IdentityReleaser)
	if _, err := index.Record(ctx, IdentityUser, "1", tenantid.System); err != nil {
		t.Fatalf("Record: %v", err)
	}
	for _, id := range []string{"", tenantid.System} {
		if err := releaser.RemoveTenantClaims(ctx, id); err != nil {
			t.Fatalf("remove %q: %v; want nothing", id, err)
		}
	}
	if _, held, _ := index.Lookup(ctx, IdentityUser, "1"); !held {
		t.Fatalf("system claim released")
	}
}

// A tenant's group claims are released beside its user and role claims;
// another tenant's group claim stays.
func TestRemoveTenantClaims_ReleasesGroups(t *testing.T) {
	ctx := context.Background()
	index, _ := newFaultableIdentityIndex(t)
	releaser := index.(IdentityReleaser)
	for _, c := range []struct {
		kind   IdentityKind
		id     string
		tenant string
	}{
		{IdentityUser, "1101", "acme"},
		{IdentityGroup, "3101", "acme"},
		{IdentityGroup, "3102", "acme"},
		{IdentityGroup, "3301", "other"},
	} {
		if _, err := index.Record(ctx, c.kind, c.id, c.tenant); err != nil {
			t.Fatalf("Record %s/%s: %v", c.kind, c.id, err)
		}
	}
	if err := releaser.RemoveTenantClaims(ctx, "acme"); err != nil {
		t.Fatalf("RemoveTenantClaims: %v", err)
	}
	if _, held, _ := index.Lookup(ctx, IdentityUser, "1101"); held {
		t.Fatalf("user claim 1101 still held after the release")
	}
	for _, id := range []string{"3101", "3102"} {
		if _, held, _ := index.Lookup(ctx, IdentityGroup, id); held {
			t.Fatalf("group claim %s still held after the release", id)
		}
	}
	if claim, held, _ := index.Lookup(ctx, IdentityGroup, "3301"); !held || claim.Tenant != "other" {
		t.Fatalf("other tenant's group claim = %+v, held %v; want it kept", claim, held)
	}
}

func TestNewTeardownAuditor_NilSinkIsNoAuditor(t *testing.T) {
	if NewTeardownAuditor(nil) != nil {
		t.Fatalf("nil sink must give no auditor")
	}
}

// A sealed tenant's home is never read by its delete: the delete succeeds,
// releases its identity claims, and tenant_deleted says the identities
// were not counted because the home was sealed (go-qrdb#1783).
func TestDeleteTenant_SealedTenantIsDeletedNotCounted(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), true, true)
			f.resolver.mu.Lock()
			f.resolver.sealed = map[string]bool{"acme": true}
			f.resolver.mu.Unlock()

			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant of a sealed tenant: %v", err)
			}
			if _, err := f.svc.GetTenant(ctx, "acme"); err == nil {
				t.Fatalf("the deleted sealed tenant still resolves")
			}
			f.assertNoIdentityOfAcme(t, ctx)
			f.assertKept(t, ctx)
			if len(f.auditor.calls) != 1 {
				t.Fatalf("audit calls = %+v, want exactly one", f.auditor.calls)
			}
			got := f.auditor.calls[0]
			if got.NotCounted != IdentitiesNotCountedSealed || got.Users != 0 || got.Roles != 0 || got.DeletionID == "" {
				t.Fatalf("audit = %+v, want not counted: sealed with a deletion id", got)
			}
		})
	}
}

// A resolve failure other than a sealed home still fails the delete closed.
func TestDeleteTenant_CountFailureOtherThanSealedFailsClosed(t *testing.T) {
	svc, err := NewKVTenantService(kvstore.NewMemoryKVStore(), slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	wired := svc.(identityTeardownService)
	ctx := adminCtx()
	if _, err := wired.CreateTenant(ctx, "acme", "acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	wired.SetIdentityCounter(failingCounter{})
	if err := wired.DeleteTenant(ctx, "acme"); !errors.Is(err, errCountFault) {
		t.Fatalf("DeleteTenant = %v, want the count failure", err)
	}
	if _, err := wired.GetTenant(ctx, "acme"); err != nil {
		t.Fatalf("a refused delete removed the tenant: %v", err)
	}
}

var errCountFault = errors.New("count fault")

type failingCounter struct{}

func (failingCounter) CountTenantIdentities(context.Context, string) (IdentityRelease, error) {
	return IdentityRelease{}, errCountFault
}

// trailSink is an audit.AuditLogger that keeps its events and answers
// Query over them, as the platform trail does.
type trailSink struct {
	mu     sync.Mutex
	events []audit.AuditEvent
}

func (s *trailSink) Emit(_ context.Context, ev audit.AuditEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

func (s *trailSink) Query(_ context.Context, f audit.Filter) (*audit.Page, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	page := &audit.Page{Total: -1}
	for _, ev := range s.events {
		if (f.Action == "" || ev.Action == f.Action) && (f.Resource == "" || ev.Resource == f.Resource) &&
			(f.TenantID == "" || ev.TenantID == f.TenantID) {
			page.Events = append(page.Events, ev)
		}
	}
	return page, nil
}

func (s *trailSink) Close() error { return nil }

func (s *trailSink) deleted() []audit.AuditEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []audit.AuditEvent
	for _, ev := range s.events {
		if ev.Action == AuditActionTenantDeleted {
			out = append(out, ev)
		}
	}
	return out
}

// Overlapping deletes of one tenant deliver exactly one tenant_deleted:
// the deletion record is written once, and delivery is idempotent by its
// deletion id (go-qrdb#1783).
func TestDeleteTenant_ConcurrentDeletesAuditOnce(t *testing.T) {
	const passes = 8
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)
			sink := &trailSink{}
			f.svc.SetTeardownAuditor(NewTeardownAuditor(sink))

			start := make(chan struct{})
			var wg sync.WaitGroup
			errs := make([]error, passes)
			for i := 0; i < passes; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					errs[i] = f.svc.DeleteTenant(ctx, "acme")
				}(i)
			}
			close(start)
			wg.Wait()
			// A pass that lost the race may report the tenant deleted or a
			// teardown to re-issue; one re-issued delete settles every one.
			_ = f.svc.DeleteTenant(ctx, "acme")

			got := sink.deleted()
			if len(got) != 1 {
				t.Fatalf("tenant_deleted events = %d (%+v), want exactly one; pass errors %v", len(got), got, errs)
			}
			if id, _ := got[0].Attributes["deletion_id"].(string); id == "" {
				t.Fatalf("tenant_deleted = %+v, want a deletion_id", got[0])
			}
		})
	}
}

// The auditor delivers each deletion id once, even when handed it again:
// a crash between emit and mark re-emits the same id, which the trail
// already holds.
func TestTeardownAuditor_DeliversADeletionIDOnce(t *testing.T) {
	ctx := context.Background()
	store := kvstore.NewMemoryKVStore()
	sink := &trailSink{}
	d := TenantDeletion{TenantID: "acme", DeletionID: "d-1", Actor: "admin-7"}
	seedDeletion(t, store, d.TenantID, d.DeletionID)
	deliver := func(what string) {
		t.Helper()
		ledger, err := newTombstoneLedger(store, d.TenantID)
		if err != nil {
			t.Fatalf("ledger: %v", err)
		}
		pending, err := NewTeardownAuditor(sink).AuditTenantDeleted(ctx, d, ledger)
		if err != nil || len(pending) != 0 {
			t.Fatalf("AuditTenantDeleted %s = %v, %v; want delivered", what, pending, err)
		}
	}
	deliver("first")
	// A fresh auditor (a restarted node) reads the ledger, not its memory.
	deliver("again")
	if got := sink.deleted(); len(got) != 1 {
		t.Fatalf("tenant_deleted events = %+v, want one", got)
	}
	// A pass that appended and lost its ledger mark: the trail is read
	// before a second append.
	clearTrails(t, store, d.TenantID)
	deliver("after a lost mark")
	if got := sink.deleted(); len(got) != 1 {
		t.Fatalf("tenant_deleted events after a lost mark = %d, want one", len(got))
	}
	d.TenantID, d.DeletionID = "beta", "d-2"
	seedDeletion(t, store, d.TenantID, d.DeletionID)
	deliver("d-2")
	if got := sink.deleted(); len(got) != 2 {
		t.Fatalf("tenant_deleted events = %d, want a second deletion audited", len(got))
	}
}

// seedDeletion writes a retired tombstone carrying deletion id to store.
func seedDeletion(t *testing.T, store undoStore, tenantID, id string) {
	t.Helper()
	ts := &Tombstone{ID: tenantID, DeletedAt: time.Now().UTC(), Deletion: &DeletionRecord{ID: id, Actor: "admin-7"}}
	if err := putTombstone(context.Background(), store, tenantID, ts); err != nil {
		t.Fatalf("seed tombstone: %v", err)
	}
}

// readRecord returns the deletion record on tenantID's tombstone.
func readRecord(t *testing.T, store undoStore, tenantID string) *DeletionRecord {
	t.Helper()
	data, err := store.Get(context.Background(), tombstoneKey(tenantID))
	if err != nil {
		t.Fatalf("read tombstone: %v", err)
	}
	var ts Tombstone
	if err := json.Unmarshal(data, &ts); err != nil || ts.Deletion == nil {
		t.Fatalf("decode tombstone %s: %v", data, err)
	}
	return ts.Deletion
}

// rewriteRecord applies fn to the deletion record on tenantID's tombstone.
func rewriteRecord(t *testing.T, store undoStore, tenantID string, fn func(*DeletionRecord)) {
	t.Helper()
	data, err := store.Get(context.Background(), tombstoneKey(tenantID))
	if err != nil {
		t.Fatalf("read tombstone: %v", err)
	}
	var ts Tombstone
	if err := json.Unmarshal(data, &ts); err != nil {
		t.Fatalf("decode tombstone: %v", err)
	}
	fn(ts.Deletion)
	next, _ := json.Marshal(&ts)
	if err := store.Put(context.Background(), tombstoneKey(tenantID), next); err != nil {
		t.Fatalf("write tombstone: %v", err)
	}
}

// clearTrails drops the per-trail ledger, as a crash before the mark would.
func clearTrails(t *testing.T, store undoStore, tenantID string) {
	t.Helper()
	rewriteRecord(t, store, tenantID, func(rec *DeletionRecord) { rec.Trails = nil })
}

var errEntryReadFault = errors.New("injected entry read fault")

var errScanCapped = errors.New("scan cap reached")

// cappedScanStore stops a Scan after limit entries and reports success, as
// the state machine backends cap a scan (10,000 entries by default); and it
// fails a Get of failKey, which its Scan skips, as MVCCEngine's prefix lookup
// skips a key whose read failed. limit <= 0 is no cap.
type cappedScanStore struct {
	*kvstoretest.GuardedMemoryStore
	limit   int
	failKey string
}

func (s *cappedScanStore) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	n := 0
	err := s.GuardedMemoryStore.Scan(ctx, prefix, func(key string, value []byte) error {
		if s.limit > 0 && n >= s.limit {
			return errScanCapped
		}
		if key == s.failKey {
			return nil
		}
		n++
		return fn(key, value)
	})
	if errors.Is(err, errScanCapped) {
		return nil
	}
	return err
}

func (s *cappedScanStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key != "" && key == s.failKey {
		return nil, errEntryReadFault
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

func newCappedScanIndex(t *testing.T, store *cappedScanStore) *kvIdentityIndex {
	t.Helper()
	index, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	return index.(*kvIdentityIndex)
}

// identityKeysOf lists the claims and entries in store, for comparing what a
// call left.
func identityKeysOf(t *testing.T, ctx context.Context, store kvstore.KVStore) []string {
	t.Helper()
	keys, err := store.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	// The teardown fences are not claims or entries: every RemoveTenantClaims
	// moves its tenant's fence, and none is ever deleted (go-qrdb#1786).
	out := keys[:0]
	for _, k := range keys {
		if !strings.HasPrefix(k, identityFenceKeyPrefix) {
			out = append(out, k)
		}
	}
	return out
}

// A tenant with more entries than a backend's scan returns loses every claim:
// the release enumerates its entries completely, never stopping at the cap
// and reporting success with claims left (go-qrdb#1787).
func TestRemoveTenantClaims_ReleasesEntriesPastAScanCap(t *testing.T) {
	ctx := context.Background()
	store := &cappedScanStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), limit: 5}
	index := newCappedScanIndex(t, store)
	for i := 0; i < 12; i++ {
		if _, err := index.Record(ctx, IdentityUser, fmt.Sprintf("u-%d", i), "acme"); err != nil {
			t.Fatalf("Record u-%d: %v", i, err)
		}
	}
	if _, err := index.Record(ctx, IdentityUser, "kept", "beta"); err != nil {
		t.Fatalf("Record for beta: %v", err)
	}
	if err := index.RemoveTenantClaims(ctx, "acme"); err != nil {
		t.Fatalf("RemoveTenantClaims: %v", err)
	}
	for _, k := range identityKeysOf(t, ctx, store) {
		if strings.HasPrefix(k, identityTenantEntriesPrefix("acme")) {
			t.Fatalf("entry %q survived the release", k)
		}
		if strings.HasPrefix(k, identityIndexKeyPrefix) && k != identityIndexKey(IdentityUser, "kept") {
			t.Fatalf("claim %q survived the release", k)
		}
	}
	if _, held, err := index.Lookup(ctx, IdentityUser, "kept"); err != nil || !held {
		t.Fatalf("beta's claim: held=%v err=%v, want it kept", held, err)
	}
}

// An entry whose token cannot be read fails the release, rather than being
// skipped and the release reported complete with its claim left; a re-issued
// release, once the read succeeds, finishes it.
func TestRemoveTenantClaims_EntryReadFaultFailsTheRelease(t *testing.T) {
	ctx := context.Background()
	store := &cappedScanStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	index := newCappedScanIndex(t, store)
	for _, id := range []string{"u-1", "u-2"} {
		if _, err := index.Record(ctx, IdentityUser, id, "acme"); err != nil {
			t.Fatalf("Record %s: %v", id, err)
		}
	}
	store.failKey = identityTenantEntryKey("acme", IdentityUser, "u-2")
	if err := index.RemoveTenantClaims(ctx, "acme"); !errors.Is(err, errEntryReadFault) {
		t.Fatalf("RemoveTenantClaims = %v, want the entry read fault", err)
	}
	if _, held, err := index.Lookup(ctx, IdentityUser, "u-2"); err != nil || !held {
		t.Fatalf("u-2's claim: held=%v err=%v; a failed release must leave it for the re-issue", held, err)
	}
	store.failKey = ""
	if err := index.RemoveTenantClaims(ctx, "acme"); err != nil {
		t.Fatalf("re-issued RemoveTenantClaims: %v", err)
	}
	if keys := identityKeysOf(t, ctx, store); len(keys) != 0 {
		t.Fatalf("the re-issued release left %v", keys)
	}
}

// A tenant id bearing a slash would build an entry prefix inside another
// tenant's entries ("acme/user" names acme's user entries): Record,
// PrepareClaim and RemoveTenantClaims refuse it before building any key, and
// write or delete nothing (go-qrdb#1787).
func TestIdentityIndex_RefusesASlashBearingTenantID(t *testing.T) {
	ctx := context.Background()
	store := &cappedScanStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	index := newCappedScanIndex(t, store)
	if _, err := index.Record(ctx, IdentityUser, "u-1", "acme"); err != nil {
		t.Fatalf("Record for acme: %v", err)
	}
	before := identityKeysOf(t, ctx, store)
	const bad = "acme/" + string(IdentityUser)

	var invalid *InvalidTenantIDCharError
	if _, err := index.Record(ctx, IdentityUser, "u-9", bad); !errors.As(err, &invalid) {
		t.Fatalf("Record(%q) = %v, want *InvalidTenantIDCharError", bad, err)
	}
	if _, _, err := index.PrepareClaim(IdentityUser, "u-9", bad); !errors.As(err, &invalid) {
		t.Fatalf("PrepareClaim(%q) = %v, want *InvalidTenantIDCharError", bad, err)
	}
	if err := index.RemoveTenantClaims(ctx, bad); !errors.As(err, &invalid) {
		t.Fatalf("RemoveTenantClaims(%q) = %v, want *InvalidTenantIDCharError", bad, err)
	}
	if after := identityKeysOf(t, ctx, store); strings.Join(before, ",") != strings.Join(after, ",") {
		t.Fatalf("a refused tenant id changed the index:\nbefore %v\nafter  %v", before, after)
	}
}

// RemoveTenantClaims writes no teardown fence for a tenant whose tombstone
// records an isolated type (barrier, volume, raft), on the first pass or a
// resumed one: Record claims nothing for such a tenant, so no create guards
// on its fence, and a fence would leave a key naming it in the system shard
// (Codex round 2 on #2075). A prefix tenant's teardown, the control, writes
// it, so the liveness source is the one the fence decision reads.
func TestRemoveTenantClaims_IsolatedTombstoneWritesNoFence(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		isolation IsolationType
		fenced    bool
	}{
		{IsolationBarrier, false},
		{IsolationVolume, false},
		{IsolationRaft, false},
		{IsolationPrefix, true},
	}
	for _, tc := range cases {
		t.Run(string(tc.isolation), func(t *testing.T) {
			tenants, err := NewKVTenantService(kvstoretest.NewGuardedMemoryStore(), slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatalf("NewKVTenantService: %v", err)
			}
			store := kvstoretest.NewGuardedMemoryStore()
			idx, err := newLiveIdentityIndex(store)
			if err != nil {
				t.Fatalf("NewIdentityIndex: %v", err)
			}
			kv := idx.(*kvIdentityIndex)
			kv.live = tenants.(*kvTenantService)

			const id = "acme"
			ts := &Tombstone{ID: id, IsolationType: tc.isolation, DeletedAt: time.Now().UTC()}
			data, err := json.Marshal(ts)
			if err != nil {
				t.Fatalf("marshal tombstone: %v", err)
			}
			if err := tenants.(*kvTenantService).store.Put(ctx, tombstoneKey(id), data); err != nil {
				t.Fatalf("write tombstone: %v", err)
			}

			// The first pass, then a resumed delete of the same tenant.
			for pass := 1; pass <= 2; pass++ {
				if err := kv.RemoveTenantClaims(ctx, id); err != nil {
					t.Fatalf("pass %d: RemoveTenantClaims: %v", pass, err)
				}
				fences, err := store.List(ctx, identityFenceKeyPrefix)
				if err != nil {
					t.Fatalf("pass %d: List fences: %v", pass, err)
				}
				if tc.fenced && len(fences) != 1 {
					t.Fatalf("pass %d: %s tenant fences = %v, want its one fence", pass, tc.isolation, fences)
				}
				if !tc.fenced && len(fences) != 0 {
					t.Fatalf("pass %d: %s tenant wrote fences %v, want none", pass, tc.isolation, fences)
				}
			}
		})
	}
}
