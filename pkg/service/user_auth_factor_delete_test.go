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

package service

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// deleteHarness is a factor service over a store that commits multi-guarded
// batches, the shape every production store resolves to.
type deleteHarness struct {
	svc   UserAuthFactorServicer
	kv    *kvstoretest.GuardedMemoryStore
	users *stubUserStateUpdater
	trail *audit.RingBuffer
}

func newDeleteHarness(t *testing.T) *deleteHarness {
	t.Helper()
	h := &deleteHarness{
		kv:    kvstoretest.NewGuardedMemoryStore(),
		users: newStubUserStateUpdater(),
		trail: audit.NewRingBuffer(16),
	}
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               h.kv,
		UserStateUpdater: h.users,
		AuditLogger:      h.trail,
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	h.svc = svc
	return h
}

// spkiFactor is an mtls factor carrying an SPKI credential, so it owns all
// three index entries a hard delete must drop.
func spkiFactor(id string, userID uint64, cred, spki string) *auth.AuthFactor {
	f := mtlsFactor(id, userID, []byte(cred))
	f.SPKICredential = []byte(spki)
	return f
}

// value reads a raw key, failing the test on a store error.
func (h *deleteHarness) value(t *testing.T, key string) []byte {
	t.Helper()
	v, err := h.kv.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get(%s): %v", key, err)
	}
	return v
}

// set decodes the user's factor-set record.
func (h *deleteHarness) set(t *testing.T, userID uint64) factorSet {
	t.Helper()
	var set factorSet
	if err := json.Unmarshal(h.value(t, factorSetKey(userID)), &set); err != nil {
		t.Fatalf("decode factor set: %v", err)
	}
	return set
}

func TestDelete_dropsEveryIndexInOneBatch(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	if err := h.svc.Add(ctx, 7, spkiFactor("keep", 7, "cred-keep", "spki-keep")); err != nil {
		t.Fatalf("Add keep: %v", err)
	}
	f := spkiFactor("gone", 7, "cred-gone", "spki-gone")
	if err := h.svc.Add(ctx, 7, f); err != nil {
		t.Fatalf("Add gone: %v", err)
	}
	before := h.set(t, 7)

	if err := h.svc.Delete(ctx, "gone", false); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	for name, key := range map[string]string{
		"primary":    primaryKey("gone"),
		"user index": userIndexKey(7, "gone"),
		"credential": lookupKeyFor(f.Type, f.Credential),
		"spki":       lookupKeyFor(f.Type, f.SPKICredential),
	} {
		if v := h.value(t, key); v != nil {
			t.Errorf("%s entry survived the delete: %q", name, v)
		}
	}
	after := h.set(t, 7)
	if _, ok := after.Active["gone"]; ok {
		t.Error("deleted factor is still in the factor set")
	}
	if _, ok := after.Active["keep"]; !ok {
		t.Error("the sibling factor left the factor set")
	}
	if after.Version != before.Version+1 {
		t.Errorf("factor-set version = %d, want %d", after.Version, before.Version+1)
	}
	if got, err := h.svc.Get(ctx, "keep"); err != nil || got.ID != "keep" {
		t.Fatalf("sibling factor: %v, %v", got, err)
	}
	if len(h.users.calls) != 0 {
		t.Fatalf("a non-last delete changed user state: %+v", h.users.calls)
	}
}

func TestDelete_secondDeleteIsNotFound(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	if err := h.svc.Add(ctx, 7, mtlsFactor("once", 7, []byte("c"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := h.svc.Delete(ctx, "once", true); err != nil {
		t.Fatalf("first Delete: %v", err)
	}
	var nf *auth.FactorNotFoundError
	if err := h.svc.Delete(ctx, "once", true); !errors.As(err, &nf) || nf.FactorID != "once" {
		t.Fatalf("second Delete: want FactorNotFoundError{once}, got %v", err)
	}
	if _, err := h.svc.Get(ctx, "once"); !errors.As(err, &nf) {
		t.Fatalf("Get after delete: want FactorNotFoundError, got %v", err)
	}
}

func TestDelete_freesCredentialForRebind(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	if err := h.svc.Add(ctx, 7, spkiFactor("first", 7, "cert", "spki")); err != nil {
		t.Fatalf("Add: %v", err)
	}
	var exists *auth.FactorAlreadyExistsError
	if err := h.svc.Add(ctx, 7, spkiFactor("again", 7, "cert", "spki")); !errors.As(err, &exists) {
		t.Fatalf("rebind before delete: want FactorAlreadyExistsError, got %v", err)
	}
	if err := h.svc.Delete(ctx, "first", true); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := h.svc.Add(ctx, 7, spkiFactor("again", 7, "cert", "spki")); err != nil {
		t.Fatalf("rebind after delete: %v", err)
	}
	got, err := h.svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("cert"))
	if err != nil || got.ID != "again" {
		t.Fatalf("lookup after rebind: %v, %v", got, err)
	}
}

func TestDelete_refusesRevokedFactor(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	if err := h.svc.Add(ctx, 7, mtlsFactor("other", 7, []byte("o"))); err != nil {
		t.Fatalf("Add other: %v", err)
	}
	f := spkiFactor("revoked", 7, "cred", "spki")
	if err := h.svc.Add(ctx, 7, f); err != nil {
		t.Fatalf("Add revoked: %v", err)
	}
	if err := h.svc.Remove(ctx, "revoked", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	var revoked *auth.FactorRevokedError
	if err := h.svc.Delete(ctx, "revoked", true); !errors.As(err, &revoked) {
		t.Fatalf("Delete revoked: want FactorRevokedError, got %v", err)
	}
	for _, key := range []string{
		primaryKey("revoked"),
		lookupKeyFor(f.Type, f.Credential),
		lookupKeyFor(f.Type, f.SPKICredential),
	} {
		if string(h.value(t, key)) == "" {
			t.Errorf("revoked factor lost %s", key)
		}
	}
	// The revocation keeps holding the credential: nothing reinstates it.
	var exists *auth.FactorAlreadyExistsError
	if err := h.svc.Add(ctx, 7, spkiFactor("reinstated", 7, "cred", "spki")); !errors.As(err, &exists) {
		t.Fatalf("re-add over a revoked factor: want FactorAlreadyExistsError, got %v", err)
	}
	if len(h.trail.Snapshot()) != 0 {
		t.Fatal("a refused delete was audited")
	}
}

func TestDelete_lastFactor(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	if err := h.svc.Add(ctx, 7, mtlsFactor("only", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	var last *auth.LastFactorError
	if err := h.svc.Delete(ctx, "only", false); !errors.As(err, &last) {
		t.Fatalf("Delete without force: want LastFactorError, got %v", err)
	}
	if h.value(t, primaryKey("only")) == nil {
		t.Fatal("a refused delete removed the factor")
	}
	if err := h.svc.Delete(ctx, "only", true); err != nil {
		t.Fatalf("Delete force: %v", err)
	}
	if active, ok := h.users.calls[7]; !ok || active {
		t.Fatalf("expected SetUserActive(7, false), got calls=%+v", h.users.calls)
	}
	if len(h.set(t, 7).Active) != 0 {
		t.Fatal("factor set still lists a factor")
	}
}

// TestDelete_keepsIndexRepointedElsewhere covers an index entry that no
// longer names the deleted factor: a rotation moves the SPKI lookup to the
// new factor, and the delete must leave that entry to its new owner.
func TestDelete_keepsIndexRepointedElsewhere(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	f := spkiFactor("old", 7, "cred-old", "shared-spki")
	if err := h.svc.Add(ctx, 7, f); err != nil {
		t.Fatalf("Add: %v", err)
	}
	spki := lookupKeyFor(f.Type, f.SPKICredential)
	if err := h.kv.Put(ctx, spki, []byte("successor")); err != nil {
		t.Fatalf("repoint: %v", err)
	}
	if err := h.svc.Delete(ctx, "old", true); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := string(h.value(t, spki)); got != "successor" {
		t.Fatalf("SPKI entry = %q, want it left to its new owner", got)
	}
	if v := h.value(t, lookupKeyFor(f.Type, f.Credential)); v != nil {
		t.Fatalf("credential entry survived: %q", v)
	}
}

func TestDelete_auditsTheDeletion(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: "acme"})
	if err := h.svc.Add(ctx, 7, mtlsFactor("f", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := h.svc.Delete(ctx, "f", true); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	events := h.trail.Snapshot()
	if len(events) != 1 {
		t.Fatalf("want one audit event, got %d", len(events))
	}
	ev := events[0]
	if ev.Action != "delete" || ev.Resource != "authfactor:f" || ev.Outcome != audit.OutcomeSuccess {
		t.Fatalf("event = %+v", ev)
	}
	if ev.Actor != "alice" || ev.TenantID != "acme" {
		t.Fatalf("event principal = %q/%q, want alice/acme", ev.Actor, ev.TenantID)
	}
	if ev.Attributes["factor_id"] != "f" || ev.Attributes["force"] != true || ev.Attributes["type"] != string(auth.AuthFactorMTLS) {
		t.Fatalf("event attributes = %+v", ev.Attributes)
	}
}

func TestDelete_rejectsEmptyID(t *testing.T) {
	h := newDeleteHarness(t)
	var invalid *auth.InvalidFactorError
	if err := h.svc.Delete(context.Background(), "", true); !errors.As(err, &invalid) {
		t.Fatalf("want InvalidFactorError, got %v", err)
	}
}

func TestDelete_requiresBatchStore(t *testing.T) {
	svc, kv := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("f", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Delete(ctx, "f", true); !errors.Is(err, ErrUserAuthFactorBatchStoreRequired) {
		t.Fatalf("want ErrUserAuthFactorBatchStoreRequired, got %v", err)
	}
	if v, _ := kv.Get(ctx, primaryKey("f")); v == nil {
		t.Fatal("a refused delete removed the factor")
	}
}

// scriptedBatchStore answers every multi-guarded batch with a fixed outcome
// once armed; before that it applies them, so the factor a test deletes can
// first be enrolled through it.
type scriptedBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	armed   bool
	applied bool
	err     error
	calls   int
}

func (s *scriptedBatchStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if !s.armed || isPrimaryReservation(guards, writes) {
		return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	}
	s.calls++
	return s.applied, s.err
}

// isPrimaryReservation reports whether a guarded write is reservePrimary's:
// one primary written where none is, guarded on the factor set. The script
// is aimed at the commits that follow, so reservations pass through.
func isPrimaryReservation(guards []kvstore.Guard, writes []kvstore.KV) bool {
	return len(writes) == 1 && len(guards) == 2 &&
		guards[0].Key == writes[0].Key && guards[0].Value == nil &&
		len(guards[1].Key) > len(userFactorSetPrefix) &&
		guards[1].Key[:len(userFactorSetPrefix)] == userFactorSetPrefix
}

func newScriptedDeleteService(t *testing.T, store *scriptedBatchStore) UserAuthFactorServicer {
	t.Helper()
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: store})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	if err := svc.Add(context.Background(), 7, mtlsFactor("f", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	store.armed = true
	return svc
}

func TestDelete_contendedFactorSetGivesUp(t *testing.T) {
	store := &scriptedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	svc := newScriptedDeleteService(t, store)
	err := svc.Delete(context.Background(), "f", true)
	var contended *FactorSetContendedError
	if !errors.As(err, &contended) || contended.UserID != 7 {
		t.Fatalf("want FactorSetContendedError{UserID: 7}, got %v", err)
	}
	if store.calls != factorSetCommitAttempts {
		t.Fatalf("attempts = %d, want %d", store.calls, factorSetCommitAttempts)
	}
}

func TestDelete_propagatesStoreError(t *testing.T) {
	boom := errors.New("proposal outcome unknown")
	store := &scriptedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), err: boom}
	svc := newScriptedDeleteService(t, store)
	if err := svc.Delete(context.Background(), "f", true); !errors.Is(err, boom) {
		t.Fatalf("want the store error, got %v", err)
	}
	if store.calls != 1 {
		t.Fatalf("an unknown outcome was retried: %d calls", store.calls)
	}
}

// TestRoutedDelete_reachesTheCallersTenant drives Delete through the routing
// service over a prefix tenant, whose namespaced store must keep the
// multi-guarded batch the hard delete commits through.
func TestRoutedDelete_reachesTheCallersTenant(t *testing.T) {
	shared := kvstoretest.NewGuardedMemoryStore()
	tenants, err := tenant.NewKVTenantService(shared, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	if _, err := tenants.CreateTenant(context.Background(), "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	res, err := tenant.NewStoreResolver(shared, nil, tenants)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	trail := audit.NewRingBuffer(4)
	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{Resolver: res, AuditLogger: trail})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}
	ctx := ctxFor("acme")
	if err := svc.Add(ctx, 1, mtlsFactor("f", 1, []byte("cert"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Delete(ctx, "f", true); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := svc.Add(ctx, 1, mtlsFactor("g", 1, []byte("cert"))); err != nil {
		t.Fatalf("rebind after delete: %v", err)
	}
	if n := len(trail.Snapshot()); n != 1 {
		t.Fatalf("routed delete audited %d events, want 1", n)
	}
}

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

// The pending-user reaper purges through these.
var (
	_ user.FactorPurger = (*userAuthFactorService)(nil)
	_ user.FactorPurger = (*routingUserAuthFactorService)(nil)
)

func newPurger(t *testing.T) (UserAuthFactorServicer, UserAuthFactorPurger) {
	t.Helper()
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kvstoretest.NewGuardedMemoryStore(),
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	purger, ok := svc.(UserAuthFactorPurger)
	if !ok {
		t.Fatal("auth factor service does not implement UserAuthFactorPurger")
	}
	return svc, purger
}

// Purge removes a revoked factor and its credential index, which a normal
// Delete still refuses, along with the active ones; another user's factors
// stay. A second purge finds nothing to do.
func TestPurge_RemovesRevokedFactorsAndIndexes(t *testing.T) {
	svc, purger := newPurger(t)
	ctx := context.Background()
	for _, f := range []*auth.AuthFactor{
		mtlsFactor("primary", 1, []byte("k1")),
		fido2Factor("backup", 1, []byte("k2")),
		mtlsFactor("other", 2, []byte("k3")),
	} {
		if err := svc.Add(ctx, f.UserID, f); err != nil {
			t.Fatalf("Add %s: %v", f.ID, err)
		}
	}
	if err := svc.Remove(ctx, "backup", false); err != nil {
		t.Fatalf("Remove backup: %v", err)
	}
	if err := svc.Delete(ctx, "backup", true); !errors.Is(err, auth.ErrFactorRevoked) {
		t.Fatalf("Delete of a revoked factor = %v, want ErrFactorRevoked", err)
	}

	n, err := purger.Purge(ctx, 1)
	if err != nil || n != 2 {
		t.Fatalf("Purge = %d, %v; want 2, nil", n, err)
	}
	if left, err := svc.List(ctx, 1); err != nil || len(left) != 0 {
		t.Fatalf("factors left after purge = %v, %v", left, err)
	}
	for typ, key := range map[auth.AuthFactorType]string{auth.AuthFactorMTLS: "k1", auth.AuthFactorFIDO2: "k2"} {
		if _, err := svc.LookupByCredentialKey(ctx, typ, []byte(key)); !errors.Is(err, auth.ErrFactorNotFound) {
			t.Fatalf("credential %s after purge = %v, want ErrFactorNotFound", key, err)
		}
	}
	if got, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k3")); err != nil || got.UserID != 2 {
		t.Fatalf("other user's factor after purge = %v, %v", got, err)
	}
	if n, err := purger.Purge(ctx, 1); err != nil || n != 0 {
		t.Fatalf("second Purge = %d, %v; want 0, nil", n, err)
	}
}

// An enrollment interrupted after the primary write but before the user
// index write leaves a primary no index entry names. Purge finds it from the
// canonical primaries and removes it with its credential reservation.
func TestPurge_RemovesPrimaryWithoutIndexEntry(t *testing.T) {
	svc, purger := newPurger(t)
	ctx := context.Background()
	kv := svc.(*userAuthFactorService).kv
	for _, f := range []*auth.AuthFactor{
		mtlsFactor("orphan", 1, []byte("k1")),
		mtlsFactor("other", 2, []byte("k3")),
	} {
		if err := svc.Add(ctx, f.UserID, f); err != nil {
			t.Fatalf("Add %s: %v", f.ID, err)
		}
	}
	deleter, ok := kv.(interface {
		Delete(context.Context, string) error
	})
	if !ok {
		t.Fatalf("test store %T cannot delete", kv)
	}
	if err := deleter.Delete(ctx, userIndexKey(1, "orphan")); err != nil {
		t.Fatalf("drop index entry: %v", err)
	}

	n, err := purger.Purge(ctx, 1)
	if err != nil || n != 1 {
		t.Fatalf("Purge = %d, %v; want 1, nil", n, err)
	}
	assertNoPrimary(t, kv, "orphan")
	if _, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k1")); !errors.Is(err, auth.ErrFactorNotFound) {
		t.Fatalf("credential after purge = %v, want ErrFactorNotFound", err)
	}
	if got, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k3")); err != nil || got.UserID != 2 {
		t.Fatalf("other user's factor after purge = %v, %v", got, err)
	}
}

// A primary record that cannot be decoded fails the purge instead of being
// skipped, since a skipped record could be the user's and survive.
func TestPurge_RefusesUndecodablePrimary(t *testing.T) {
	svc, purger := newPurger(t)
	ctx := context.Background()
	kv := svc.(*userAuthFactorService).kv
	if err := svc.Add(ctx, 1, mtlsFactor("primary", 1, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := kv.Put(ctx, primaryKey("garbled"), []byte("{not json")); err != nil {
		t.Fatalf("Put garbled primary: %v", err)
	}
	var decodeErr *FactorSetDecodeError
	if _, err := purger.Purge(ctx, 1); !errors.As(err, &decodeErr) {
		t.Fatalf("Purge over an undecodable primary = %v, want FactorSetDecodeError", err)
	}
}

// Purge seals the user's factor set first, so an enrollment that arrives
// after it began -- the reaper's claim-to-purge window -- is refused rather
// than leaving a factor behind for a deleted account.
func TestPurge_SealRefusesLaterEnrollment(t *testing.T) {
	svc, purger := newPurger(t)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("first", 7, []byte("k7"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if _, err := purger.Purge(ctx, 7); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	err := svc.Add(ctx, 7, mtlsFactor("late", 7, []byte("k8")))
	if !errors.Is(err, ErrFactorSetSealed) {
		t.Fatalf("enrollment after purge = %v, want ErrFactorSetSealed", err)
	}
	if _, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k8")); !errors.Is(err, auth.ErrFactorNotFound) {
		t.Fatalf("refused enrollment left its credential index: %v", err)
	}

	// A user that never enrolled is sealed too.
	if _, err := purger.Purge(ctx, 8); err != nil {
		t.Fatalf("Purge of a user without factors: %v", err)
	}
	if err := svc.Add(ctx, 8, mtlsFactor("fresh", 8, []byte("k9"))); !errors.Is(err, ErrFactorSetSealed) {
		t.Fatalf("first enrollment after purge = %v, want ErrFactorSetSealed", err)
	}
}

// TestPurge_ReaperEventsCarryTheRoutedTenant purges as the pending reaper
// does: no caller identity, a context routed to the account's tenant. Each
// factor deletion must name that tenant, so a tenant-filtered audit query
// finds it.
func TestPurge_ReaperEventsCarryTheRoutedTenant(t *testing.T) {
	h := newDeleteHarness(t)
	purger, ok := h.svc.(UserAuthFactorPurger)
	if !ok {
		t.Fatal("auth factor service does not implement UserAuthFactorPurger")
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	for _, f := range []*auth.AuthFactor{
		mtlsFactor("primary", 1, []byte("k1")),
		fido2Factor("backup", 1, []byte("k2")),
	} {
		if err := h.svc.Add(ctx, f.UserID, f); err != nil {
			t.Fatalf("Add %s: %v", f.ID, err)
		}
	}
	if n, err := purger.Purge(ctx, 1); err != nil || n != 2 {
		t.Fatalf("Purge = %d, %v; want 2, nil", n, err)
	}
	page, err := h.trail.Query(context.Background(), audit.Filter{TenantID: "acme"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	deleted := map[string]bool{}
	for _, ev := range page.Events {
		if ev.Action == "delete" {
			if ev.TenantID != "acme" {
				t.Fatalf("event %+v outside the tenant filter", ev)
			}
			deleted[ev.Resource] = true
		}
	}
	if !deleted["authfactor:primary"] || !deleted["authfactor:backup"] {
		t.Fatalf("tenant-filtered delete events = %v, want both factors", deleted)
	}
}

// sealRaceKV runs beforeReserve once, just before a factor primary's
// reservation, standing in for a purge on another node that lands while an
// enrollment is delayed before its reservation. From then on every attempt
// to remove that primary fails, standing in for a rollback that never runs.
type sealRaceKV struct {
	*kvstoretest.GuardedMemoryStore
	primary       string
	beforeReserve func()
	failRelease   bool
}

var errReleaseLost = errors.New("rollback lost")

func (s *sealRaceKV) reserving(key string) {
	if hook := s.beforeReserve; hook != nil && key == s.primary {
		s.beforeReserve = nil
		hook()
		s.failRelease = true
	}
}

func (s *sealRaceKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	s.reserving(key)
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

func (s *sealRaceKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if isPrimaryReservation(guards, writes) {
		s.reserving(writes[0].Key)
		return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	}
	if s.failRelease {
		for _, g := range guards {
			if g.Key == s.primary {
				return false, errReleaseLost
			}
		}
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

func (s *sealRaceKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if s.failRelease && key == s.primary {
		return false, errReleaseLost
	}
	return s.GuardedMemoryStore.CompareAndDelete(ctx, key, expected)
}

func (s *sealRaceKV) Delete(ctx context.Context, key string) error {
	if s.failRelease && key == s.primary {
		return errReleaseLost
	}
	return s.GuardedMemoryStore.Delete(ctx, key)
}

func TestPurge_EnrollmentDelayedPastTheSealLeavesNoPrimary(t *testing.T) {
	ctx := context.Background()
	kv := &sealRaceKV{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	newNode := func() UserAuthFactorServicer {
		svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
			KV:               kv,
			UserStateUpdater: newStubUserStateUpdater(),
			AuditLogger:      audit.NewRingBuffer(16),
		})
		if err != nil {
			t.Fatalf("NewUserAuthFactorService: %v", err)
		}
		return svc
	}
	enroller, reaper := newNode(), newNode()
	purger, ok := reaper.(UserAuthFactorPurger)
	if !ok {
		t.Fatal("auth factor service does not implement UserAuthFactorPurger")
	}

	f := mtlsFactor("late", 1, []byte("k1"))
	kv.primary = primaryKey(f.ID)
	var purged int
	var purgeErr error
	kv.beforeReserve = func() { purged, purgeErr = purger.Purge(ctx, 1) }

	if err := enroller.Add(ctx, f.UserID, f); err == nil {
		t.Fatal("enrollment delayed past the purge seal succeeded")
	}
	// The purge may or may not have found the reservation; either way it
	// must succeed and no primary may outlive it.
	if purgeErr != nil {
		t.Fatalf("Purge = %d, %v; want no error", purged, purgeErr)
	}
	raw, err := kv.Get(ctx, primaryKey(f.ID))
	if err != nil {
		t.Fatalf("Get primary: %v", err)
	}
	if raw != nil {
		t.Fatal("a delayed enrollment left a primary record after the purge")
	}
}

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

// interleavingStore runs hook once, right after the first successful write of
// trigger, so a second node's call lands at that exact point of the first
// node's add. The second node uses the bare store and never fires the hook.
type interleavingStore struct {
	*kvstoretest.GuardedMemoryStore
	trigger string
	hook    func()
	fired   bool
}

func (s *interleavingStore) wrote(key string) {
	if key == s.trigger && !s.fired {
		s.fired = true
		s.hook()
	}
}

func (s *interleavingStore) Put(ctx context.Context, key string, value []byte) error {
	if err := s.GuardedMemoryStore.Put(ctx, key, value); err != nil {
		return err
	}
	s.wrote(key)
	return nil
}

func (s *interleavingStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	stored, err := s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
	if stored {
		s.wrote(key)
	}
	return stored, err
}

func (s *interleavingStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	swapped, err := s.GuardedMemoryStore.CompareAndSwap(ctx, key, expected, next)
	if swapped {
		s.wrote(key)
	}
	return swapped, err
}

func (s *interleavingStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	applied, err := s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	if applied {
		for _, w := range writes {
			s.wrote(w.Key)
		}
	}
	return applied, err
}

// raceHarness is two nodes' factor services over one store: enrolling adds
// through the interleaving store, other acts from inside its hook.
type raceHarness struct {
	kv        *kvstoretest.GuardedMemoryStore
	store     *interleavingStore
	enrolling UserAuthFactorServicer
	other     UserAuthFactorServicer
}

func newRaceHarness(t *testing.T, trigger string) *raceHarness {
	t.Helper()
	h := &raceHarness{kv: kvstoretest.NewGuardedMemoryStore()}
	h.store = &interleavingStore{GuardedMemoryStore: h.kv, trigger: trigger}
	var err error
	if h.enrolling, err = NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: h.store}); err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	if h.other, err = NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: h.kv}); err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	return h
}

// requireGone fails unless f has no primary record, no index entry and no
// factor-set membership left, and its credential can be enrolled again.
func (h *raceHarness) requireGone(t *testing.T, f *auth.AuthFactor) {
	t.Helper()
	ctx := context.Background()
	for _, key := range append(factorIndexKeys(f), primaryKey(f.ID)) {
		if v, err := h.kv.Get(ctx, key); err != nil || v != nil {
			t.Errorf("%s = %q, %v after the delete; want it gone", key, v, err)
		}
	}
	var set factorSet
	raw, err := h.kv.Get(ctx, factorSetKey(f.UserID))
	if err != nil {
		t.Fatalf("Get factor set: %v", err)
	}
	if raw != nil {
		if err := json.Unmarshal(raw, &set); err != nil {
			t.Fatalf("decode factor set: %v", err)
		}
	}
	if _, ok := set.Active[f.ID]; ok {
		t.Errorf("deleted factor %s is still in the factor set", f.ID)
	}
	if err := h.other.Add(ctx, f.UserID, mtlsFactor("rebound", f.UserID, f.Credential)); err != nil {
		t.Errorf("credential still reserved after the delete: %v", err)
	}
}

// TestAddDeleteRace_deleteAfterFactorSetCommit lands a hard Delete right after
// the add's factor-set entry commits. The add's index entries must not be
// written after it: they would name a deleted factor and keep its credential
// reserved.
func TestAddDeleteRace_deleteAfterFactorSetCommit(t *testing.T) {
	h := newRaceHarness(t, factorSetKey(7))
	ctx := context.Background()
	f := mtlsFactor("f", 7, []byte("cred"))
	var deleteErr error
	h.store.hook = func() { deleteErr = h.other.Delete(ctx, "f", true) }

	if err := h.enrolling.Add(ctx, 7, f); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if !h.store.fired {
		t.Fatal("the add never committed the factor set")
	}
	if deleteErr != nil {
		t.Fatalf("Delete: %v", deleteErr)
	}
	h.requireGone(t, f)
}

// TestAddDeleteRace_deleteBeforeFactorSetCommit lands a hard Delete between
// the add's primary record and its factor-set commit. The add must be refused
// rather than enrol a factor whose record is gone.
func TestAddDeleteRace_deleteBeforeFactorSetCommit(t *testing.T) {
	h := newRaceHarness(t, primaryKey("f"))
	ctx := context.Background()
	f := mtlsFactor("f", 7, []byte("cred"))
	var deleteErr error
	h.store.hook = func() { deleteErr = h.other.Delete(ctx, "f", true) }

	var nf *auth.FactorNotFoundError
	if err := h.enrolling.Add(ctx, 7, f); !errors.As(err, &nf) || nf.FactorID != "f" {
		t.Fatalf("Add: want FactorNotFoundError{f}, got %v", err)
	}
	if deleteErr != nil {
		t.Fatalf("Delete: %v", deleteErr)
	}
	h.requireGone(t, f)
}

// TestAddRace_credentialClaimedBeforeCommit enrols the same credential on
// another node between the add's duplicate check and its commit. The add must
// be refused and leave the other node's index entry alone.
func TestAddRace_credentialClaimedBeforeCommit(t *testing.T) {
	h := newRaceHarness(t, primaryKey("f"))
	ctx := context.Background()
	var otherErr error
	h.store.hook = func() { otherErr = h.other.Add(ctx, 8, mtlsFactor("g", 8, []byte("cred"))) }

	var exists *auth.FactorAlreadyExistsError
	if err := h.enrolling.Add(ctx, 7, mtlsFactor("f", 7, []byte("cred"))); !errors.As(err, &exists) || exists.FactorID != "g" {
		t.Fatalf("Add: want FactorAlreadyExistsError{g}, got %v", err)
	}
	if otherErr != nil {
		t.Fatalf("other Add: %v", otherErr)
	}
	if v, _ := h.kv.Get(ctx, primaryKey("f")); v != nil {
		t.Error("the refused add's primary record was not released")
	}
	got, err := h.other.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("cred"))
	if err != nil || got.ID != "g" {
		t.Fatalf("lookup = %v, %v; want the other node's factor g", got, err)
	}
}

func TestAdd_contendedEnrollmentGivesUp(t *testing.T) {
	store := &scriptedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true}
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: store})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	var contended *FactorSetContendedError
	if err := svc.Add(context.Background(), 7, mtlsFactor("f", 7, []byte("k"))); !errors.As(err, &contended) || contended.UserID != 7 {
		t.Fatalf("want FactorSetContendedError{UserID: 7}, got %v", err)
	}
	if store.calls != factorSetCommitAttempts {
		t.Fatalf("attempts = %d, want %d", store.calls, factorSetCommitAttempts)
	}
	if v, _ := store.Get(context.Background(), primaryKey("f")); v != nil {
		t.Fatal("a refused add left its primary record")
	}
}

func TestAdd_enrollmentStoreErrorKeepsPrimary(t *testing.T) {
	boom := errors.New("proposal outcome unknown")
	store := &scriptedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true, err: boom}
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: store})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	if err := svc.Add(context.Background(), 7, mtlsFactor("f", 7, []byte("k"))); !errors.Is(err, boom) {
		t.Fatalf("want the store error, got %v", err)
	}
	if store.calls != 1 {
		t.Fatalf("an unknown outcome was retried: %d calls", store.calls)
	}
	// The batch may have applied, so the record it guards on stays.
	if v, _ := store.Get(context.Background(), primaryKey("f")); v == nil {
		t.Fatal("an add with an unknown outcome released its primary record")
	}
}
