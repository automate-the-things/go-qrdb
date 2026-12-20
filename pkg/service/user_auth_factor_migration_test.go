// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// newLiveIdentityIndex builds an identity index over store that reads the
// tenants' tombstones from it, as the daemon's index reads them from its
// tenant service: an index without a reader refuses a deletable tenant's
// claim (Codex round 3 on #2075, finding 3).
func newLiveIdentityIndex(store kvstore.KVStore) (tenant.IdentityIndex, error) {
	live, err := tenant.NewKVTenantService(store, nil)
	if err != nil {
		return nil, err
	}
	return tenant.NewIdentityIndex(store, live)
}

// discardLogger keeps migration output out of test logs without discarding
// the code path that produces it.
func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// ownersFor returns the PRODUCTION identity index over the harness resolver.
// The migration's whole refusal rule turns on what this index answers for an
// unclaimed id, so a stub here would be a test of the stub.
func ownersFor(t *testing.T, h *factorTenantHarness) tenant.IdentityIndex {
	t.Helper()
	owners, err := tenant.NewResolvedIdentityIndex(h.res)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	return owners
}

// claimUser records a user id as belonging to a tenant, which is what
// pkg/user's store does when it creates a user.
func claimUser(t *testing.T, owners tenant.IdentityIndex, userID uint64, tenantID string) {
	t.Helper()
	if _, err := owners.Record(context.Background(), tenant.IdentityUser, tenant.IdentityID(userID), tenantID); err != nil {
		t.Fatalf("Record(%d -> %s): %v", userID, tenantID, err)
	}
}

// legacyClaimUser writes the index entry an isolated tenant's user carried
// before isolated tenants were homed. Record no longer claims for such a
// tenant, but an entry written then still names it, and the migration must
// still route the user's legacy factors by it. Only the global claim key is
// written: the per-tenant entry (go-qrdb#1787) postdates that layout, so a
// legacy record never carries one.
//
// The claim is prepared on an index fixed to the system tenant's store, which
// locates no homes: the routed index refuses to prepare an isolated tenant's
// claim, because Record writes none, and this seeds exactly the claim the old
// layout wrote. Its keys are the routed index's, since both reach the system
// tenant's resolved store.
func legacyClaimUser(t *testing.T, h *factorTenantHarness, userID uint64, tenantID string) {
	t.Helper()
	ctx := context.Background()
	system, err := h.res.Resolve(ctx, tenantid.System)
	if err != nil {
		t.Fatalf("Resolve(system): %v", err)
	}
	legacy, err := newLiveIdentityIndex(system)
	if err != nil {
		t.Fatalf("NewIdentityIndex(system): %v", err)
	}
	kvs, _, err := legacy.PrepareClaim(tenant.IdentityUser, tenant.IdentityID(userID), tenantID)
	if err != nil {
		t.Fatalf("PrepareClaim(%d -> %s): %v", userID, tenantID, err)
	}
	written := 0
	for _, kv := range kvs {
		if strings.Contains(kv.Key, "identity_idx/by-tenant/") {
			continue
		}
		if err := system.Put(ctx, kv.Key, kv.Value); err != nil {
			t.Fatalf("Put(%s): %v", kv.Key, err)
		}
		written++
	}
	if written != 1 {
		t.Fatalf("legacy claim of %d wrote %d keys, want the one global claim", userID, written)
	}
}

// writeLegacyFactor writes a factor's records at the flat, untenanted root —
// the exact layout every pre-routing build produced.
func writeLegacyFactor(t *testing.T, store kvstore.KVStore, f *auth.AuthFactor) {
	t.Helper()
	data, err := json.Marshal(f)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	ctx := context.Background()
	if err := store.Put(ctx, primaryKey(f.ID), data); err != nil {
		t.Fatalf("put primary: %v", err)
	}
	if err := store.Put(ctx, userIndexKey(f.UserID, f.ID), []byte(f.ID)); err != nil {
		t.Fatalf("put user index: %v", err)
	}
	if len(f.Credential) > 0 {
		if err := store.Put(ctx, lookupKeyFor(f.Type, f.Credential), []byte(f.ID)); err != nil {
			t.Fatalf("put lookup: %v", err)
		}
	}
	if len(f.SPKICredential) > 0 {
		if err := store.Put(ctx, lookupKeyFor(f.Type, f.SPKICredential), []byte(f.ID)); err != nil {
			t.Fatalf("put spki lookup: %v", err)
		}
	}
}

// flatKeyCount counts everything still sitting in the untenanted keyspace.
func flatKeyCount(t *testing.T, store kvstore.KVStore) int {
	t.Helper()
	total := 0
	for _, prefix := range []string{userFactorPrimaryPrefix, userFactorByUserPrefix, userFactorLookupPrefix} {
		keys, err := store.List(context.Background(), prefix)
		if err != nil {
			t.Fatalf("List(%s): %v", prefix, err)
		}
		total += len(keys)
	}
	return total
}

// ---------------------------------------------------------------------------
// The happy path
// ---------------------------------------------------------------------------

// TestMigrateFactorsPlacesRecordsInTheOwningTenant asserts a legacy record
// moves into the tenant its user belongs to, resolves there afterwards, does
// NOT resolve in another tenant, and leaves nothing behind at the root.
func TestMigrateFactorsPlacesRecordsInTheOwningTenant(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	owners := ownersFor(t, h)
	claimUser(t, owners, 1001, "acme")

	cred := []byte("legacy-credential")
	writeLegacyFactor(t, h.shared, mtlsFactor("legacy-1", 1001, cred))

	report, err := MigrateFactorsToTenants(context.Background(), h.shared, h.res, owners, discardLogger())
	if err != nil {
		t.Fatalf("MigrateFactorsToTenants: %v", err)
	}
	if report.Scanned != 1 || report.Migrated != 1 || len(report.Refusals) != 0 {
		t.Fatalf("report = %+v, want scanned 1 migrated 1 refused 0", report)
	}

	got, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, cred)
	if err != nil {
		t.Fatalf("acme cannot resolve its migrated factor: %v", err)
	}
	if got.ID != "legacy-1" {
		t.Fatalf("resolved %q, want legacy-1", got.ID)
	}
	if _, err := h.svc.LookupByCredentialKey(ctxFor("globex"), auth.AuthFactorMTLS, cred); err == nil {
		t.Fatal("globex resolved a factor migrated into acme")
	}
	if n := flatKeyCount(t, h.shared); n != 0 {
		t.Fatalf("%d legacy key(s) survived the migration", n)
	}
}

// TestMigrateFactorsMovesTheSPKIIndex asserts the renewal-stable secondary
// lookup key travels with the record. Losing it would silently break login
// for every certificate renewed with the same keypair — the exact failure the
// SPKI index exists to prevent.
func TestMigrateFactorsMovesTheSPKIIndex(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 7, "acme")

	f := mtlsFactor("legacy-spki", 7, []byte("cert-der"))
	f.SPKICredential = []byte("spki-digest")
	writeLegacyFactor(t, h.shared, f)

	if _, err := MigrateFactorsToTenants(context.Background(), h.shared, h.res, owners, discardLogger()); err != nil {
		t.Fatalf("MigrateFactorsToTenants: %v", err)
	}
	got, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("spki-digest"))
	if err != nil {
		t.Fatalf("SPKI lookup after migration: %v", err)
	}
	if got.ID != "legacy-spki" {
		t.Fatalf("resolved %q", got.ID)
	}
}

// TestMigrateFactorsPreservesUnknownFields asserts the record is copied
// verbatim rather than re-marshalled, so a field written by a newer build
// survives a migration run by an older one.
func TestMigrateFactorsPreservesUnknownFields(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 3, "acme")

	raw := []byte(`{"id":"verbatim","user_id":3,"type":"mtls","credential":"Y3JlZA==","future_field":"kept"}`)
	if err := h.shared.Put(context.Background(), primaryKey("verbatim"), raw); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := MigrateFactorsToTenants(context.Background(), h.shared, h.res, owners, discardLogger()); err != nil {
		t.Fatalf("MigrateFactorsToTenants: %v", err)
	}
	stored, err := h.shared.Get(context.Background(), tenant.IdentityNamespace("acme")+primaryKey("verbatim"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(stored, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded["future_field"] != "kept" {
		t.Fatalf("unknown field dropped: %v", decoded)
	}
}

// TestMigrateFactorsIsResumable asserts a second run over an already-migrated
// store is a no-op rather than an error or a duplicate, which is what makes an
// interrupted run safe to finish.
func TestMigrateFactorsIsResumable(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 8, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("twice", 8, []byte("cred-twice")))

	if _, err := MigrateFactorsToTenants(context.Background(), h.shared, h.res, owners, discardLogger()); err != nil {
		t.Fatalf("first run: %v", err)
	}
	report, err := MigrateFactorsToTenants(context.Background(), h.shared, h.res, owners, discardLogger())
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if report.Scanned != 0 || report.Migrated != 0 || report.Pruned != 0 {
		t.Fatalf("second run was not a no-op: %+v", report)
	}
	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("cred-twice")); err != nil {
		t.Fatalf("record damaged by the second run: %v", err)
	}
}

// TestMigrateFactorsPrunesDanglingIndexEntries asserts a legacy index entry
// naming a record that no longer exists — the tail of an interrupted run — is
// removed rather than left as a credential-shaped key nothing reads.
func TestMigrateFactorsPrunesDanglingIndexEntries(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	ctx := context.Background()

	if err := h.shared.Put(ctx, lookupKeyFor(auth.AuthFactorMTLS, []byte("ghost")), []byte("gone")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := h.shared.Put(ctx, userIndexKey(99, "gone"), []byte("gone")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	report, err := MigrateFactorsToTenants(ctx, h.shared, h.res, owners, discardLogger())
	if err != nil {
		t.Fatalf("MigrateFactorsToTenants: %v", err)
	}
	if report.Pruned != 2 {
		t.Fatalf("pruned %d, want 2", report.Pruned)
	}
	if n := flatKeyCount(t, h.shared); n != 0 {
		t.Fatalf("%d dangling key(s) survived", n)
	}
}

// ---------------------------------------------------------------------------
// The refusal path — the part the ruling on go-qrdb#393 asked for by name
// ---------------------------------------------------------------------------

// TestMigrateFactorsRefusesAnUnindexedOwner asserts a record whose owning
// tenant cannot be established is REFUSED: named in a typed error, left
// exactly where it is, and placed in no tenant at all. Defaulting it into the
// caller's tenant, the system tenant, or the only tenant that exists is the
// silent mis-assignment this test exists to forbid.
func TestMigrateFactorsRefusesAnUnindexedOwner(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	cred := []byte("orphan-credential")
	writeLegacyFactor(t, h.shared, mtlsFactor("orphan", 4242, cred))

	report, err := MigrateFactorsToTenants(context.Background(), h.shared, h.res, owners, discardLogger())
	var refused *FactorMigrationRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("want *FactorMigrationRefusedError, got %T: %v", err, err)
	}
	if len(refused.Refusals) != 1 {
		t.Fatalf("refusals = %d, want 1", len(refused.Refusals))
	}
	r := refused.Refusals[0]
	if !errors.Is(r.Err, ErrFactorOwnerUnindexed) {
		t.Fatalf("reason = %v, want ErrFactorOwnerUnindexed", r.Err)
	}
	if r.FactorID != "orphan" || r.UserID != 4242 {
		t.Fatalf("refusal does not name the record: %+v", r)
	}
	if report.Migrated != 0 {
		t.Fatalf("migrated %d records despite the refusal", report.Migrated)
	}

	// The record is still at the root, and nowhere else.
	if v, err := h.shared.Get(context.Background(), primaryKey("orphan")); err != nil || len(v) == 0 {
		t.Fatal("the refused record was removed from the legacy keyspace")
	}
	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, cred); err == nil {
		t.Fatal("a refused record was placed in a guessed tenant")
	}
}

// TestMigrateFactorsPlacesWhatItCanAlongsideARefusal asserts a refusal does
// not abandon the records whose owners ARE known: the run is per record, so
// one orphan cannot strand every other credential in the deployment.
func TestMigrateFactorsPlacesWhatItCanAlongsideARefusal(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 1, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("placeable", 1, []byte("good-cred")))
	writeLegacyFactor(t, h.shared, mtlsFactor("orphan", 4242, []byte("orphan-cred")))

	report, err := MigrateFactorsToTenants(context.Background(), h.shared, h.res, owners, discardLogger())
	var refused *FactorMigrationRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("want *FactorMigrationRefusedError, got %v", err)
	}
	if report.Migrated != 1 || len(report.Refusals) != 1 {
		t.Fatalf("report = %+v, want migrated 1 refused 1", report)
	}
	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("good-cred")); err != nil {
		t.Fatalf("the placeable record was not placed: %v", err)
	}
}

// TestMigrateFactorsRefusesRecordsItCannotRead covers the two remaining
// refusal reasons: a record naming no user, and a value that is not a factor.
func TestMigrateFactorsRefusesRecordsItCannotRead(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	ctx := context.Background()

	writeLegacyFactor(t, h.shared, mtlsFactor("no-owner", 0, []byte("c1")))
	if err := h.shared.Put(ctx, primaryKey("corrupt"), []byte("{not json")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	_, err := MigrateFactorsToTenants(ctx, h.shared, h.res, owners, discardLogger())
	var refused *FactorMigrationRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("want *FactorMigrationRefusedError, got %v", err)
	}
	reasons := map[string]error{}
	for _, r := range refused.Refusals {
		reasons[r.Key] = r.Err
	}
	if got := reasons[primaryKey("no-owner")]; !errors.Is(got, ErrFactorOwnerAbsent) {
		t.Errorf("no-owner reason = %v, want ErrFactorOwnerAbsent", got)
	}
	if got := reasons[primaryKey("corrupt")]; !errors.Is(got, ErrFactorRecordUnreadable) {
		t.Errorf("corrupt reason = %v, want ErrFactorRecordUnreadable", got)
	}
	if msg := refused.Error(); msg == "" || !strings.Contains(msg, "no-owner") {
		t.Errorf("the error does not name the refused records: %q", msg)
	}
}

// TestMigrateFactorsRejectsMissingDependencies asserts the entry point refuses
// rather than silently doing nothing when a dependency is absent.
func TestMigrateFactorsRejectsMissingDependencies(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	ctx := context.Background()

	for name, call := range map[string]func() error{
		"nil store":    func() error { _, e := MigrateFactorsToTenants(ctx, nil, h.res, owners, nil); return e },
		"nil resolver": func() error { _, e := MigrateFactorsToTenants(ctx, h.shared, nil, owners, nil); return e },
		"nil owners":   func() error { _, e := MigrateFactorsToTenants(ctx, h.shared, h.res, nil, nil); return e },
	} {
		err := call()
		var invalid *auth.InvalidFactorError
		if !errors.As(err, &invalid) {
			t.Errorf("%s: want *auth.InvalidFactorError, got %v", name, err)
		}
	}
}

// ---------------------------------------------------------------------------
// The migration runs inside the service, before it serves anything
// ---------------------------------------------------------------------------

// newMigratingHarness builds a routed service carrying the legacy store, which
// is how every composition root wires it.
func newMigratingHarness(t *testing.T, tenantIDs ...string) *factorTenantHarness {
	t.Helper()
	h := newFactorTenantHarness(t, tenantIDs...)
	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{
		Resolver:    h.res,
		LegacyStore: h.shared,
		Logger:      discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}
	h.svc = svc
	return h
}

// TestRoutedServiceMigratesBeforeItServes asserts a credential enrolled before
// routing existed resolves through the routed service without any separate
// migration call — the ordering the composition roots must not be able to get
// wrong.
func TestRoutedServiceMigratesBeforeItServes(t *testing.T) {
	h := newMigratingHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 21, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("pre-routing", 21, []byte("old-cred")))

	got, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("old-cred"))
	if err != nil {
		t.Fatalf("a credential enrolled before routing no longer resolves: %v", err)
	}
	if got.ID != "pre-routing" {
		t.Fatalf("resolved %q", got.ID)
	}
	if n := flatKeyCount(t, h.shared); n != 0 {
		t.Fatalf("%d legacy key(s) survived", n)
	}
}

// TestRoutedServiceMigratesExactlyOnce asserts the migration is one-shot: a
// record written to the legacy keyspace AFTER the first call is not swept up,
// so the migration is not a standing background rewrite of the root keyspace.
func TestRoutedServiceMigratesExactlyOnce(t *testing.T) {
	h := newMigratingHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 22, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("first", 22, []byte("first-cred")))

	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("first-cred")); err != nil {
		t.Fatalf("first lookup: %v", err)
	}

	writeLegacyFactor(t, h.shared, mtlsFactor("second", 22, []byte("second-cred")))
	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("second-cred")); err == nil {
		t.Fatal("a record written to the legacy keyspace after the migration was still picked up")
	}
	if v, err := h.shared.Get(context.Background(), primaryKey("second")); err != nil || len(v) == 0 {
		t.Fatal("the later legacy record was moved by a second migration run")
	}
}

// TestRoutedServiceServesDespiteARefusal asserts a refused record is reported
// but does not withhold the surface: every other credential keeps working, and
// the refused record resolves for nobody.
func TestRoutedServiceServesDespiteARefusal(t *testing.T) {
	h := newMigratingHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 1, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("placeable", 1, []byte("good-cred")))
	writeLegacyFactor(t, h.shared, mtlsFactor("orphan", 4242, []byte("orphan-cred")))

	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("good-cred")); err != nil {
		t.Fatalf("placeable credential does not resolve: %v", err)
	}
	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("orphan-cred")); err == nil {
		t.Fatal("the refused record resolves; it must resolve for nobody")
	}
	if v, err := h.shared.Get(context.Background(), primaryKey("orphan")); err != nil || len(v) == 0 {
		t.Fatal("the refused record was removed from the legacy keyspace")
	}
}

// failingLegacyStore is a legacy store whose List fails the way a Raft read
// does on a shard with no leader yet, then succeeds.
type failingLegacyStore struct {
	kvstore.KVStore
	failures atomic.Int32
}

// ErrNoLeaderForTest stands in for the store's own not-leader error.
var ErrNoLeaderForTest = errors.New("service: not leader for shard 1, leader unknown")

func (s *failingLegacyStore) List(ctx context.Context, prefix string) ([]string, error) {
	if s.failures.Add(-1) >= 0 {
		return nil, ErrNoLeaderForTest
	}
	return s.KVStore.List(ctx, prefix)
}

// TestRoutedServiceRetriesAFailedMigration asserts a store failure does not
// consume the one-shot: the caller is told, and the next call tries again.
//
// This is the case that made the migration lazy. A composition root builds its
// services while the shard is still electing, so a linearizable read at
// construction fails on a node that is otherwise healthy; consuming the attempt
// there would leave every legacy record stranded for the life of the process.
func TestRoutedServiceRetriesAFailedMigration(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 23, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("retried", 23, []byte("retried-cred")))

	legacy := &failingLegacyStore{KVStore: h.shared}
	legacy.failures.Store(1)
	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{
		Resolver:    h.res,
		LegacyStore: legacy,
		Logger:      discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}

	_, err = svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("retried-cred"))
	if !errors.Is(err, ErrNoLeaderForTest) {
		t.Fatalf("the store failure was not surfaced: %v", err)
	}
	got, err := svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("retried-cred"))
	if err != nil {
		t.Fatalf("the retry did not run the migration: %v", err)
	}
	if got.ID != "retried" {
		t.Fatalf("resolved %q", got.ID)
	}
}

// TestRoutedServiceWithoutALegacyStoreSkipsTheMigration asserts a nil legacy
// store is simply no migration, not an error and not a scan of the root.
func TestRoutedServiceWithoutALegacyStoreSkipsTheMigration(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 24, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("untouched", 24, []byte("untouched-cred")))

	// h.svc was built with no LegacyStore.
	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("untouched-cred")); err == nil {
		t.Fatal("a service with no legacy store resolved a legacy record")
	}
	if v, err := h.shared.Get(context.Background(), primaryKey("untouched")); err != nil || len(v) == 0 {
		t.Fatal("a service with no legacy store moved a legacy record")
	}
}

// ---------------------------------------------------------------------------
// A destination that is merely unreachable
//
// Every type below is the PRODUCTION one, including the sealed state: a
// dedicated-isolation tenant created through the real tenant service, resolved
// by the real StoreResolver with no barrier registry, fails closed with
// tenant.ErrTenantSealed. That is the same answer a self-managed barrier tenant
// gives from creation until its admin unseals it, and the same answer a node
// that does not host a tenant's barrier gives until key delivery arrives. No
// double is involved, so the scenario cannot be truer than the code.
// ---------------------------------------------------------------------------

// sealedTenant provisions a dedicated-isolation tenant whose store the harness
// resolver cannot reach, and returns its id.
func sealedTenant(t *testing.T, h *factorTenantHarness, id string) string {
	t.Helper()
	if _, err := h.tenants.CreateTenant(context.Background(), id, id, tenant.IsolationVolume, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(%s): %v", id, err)
	}
	if _, err := h.res.Resolve(context.Background(), id); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("the harness resolver reaches %s (%v); the test would not exercise an unreachable destination", id, err)
	}
	return id
}

// TestMigrateFactorsRefusesAnUnreachableTenantAndCompletesTheRun asserts a
// destination that cannot be reached is a per-record REFUSAL rather than a
// failure of the run.
//
// It is the defect this case exists for: classified as a store failure, one
// record owned by a sealed tenant aborted the run, and because the run gates
// the routed service it took every OTHER tenant's login down with it —
// permanently, since nothing deletes the record and every retry reaches it
// again.
func TestMigrateFactorsRefusesAnUnreachableTenantAndCompletesTheRun(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	sealed := sealedTenant(t, h, "sealedco")
	owners := ownersFor(t, h)
	legacyClaimUser(t, h, 900, sealed)
	claimUser(t, owners, 1, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("sealed-owned", 900, []byte("sealed-cred")))
	writeLegacyFactor(t, h.shared, mtlsFactor("healthy", 1, []byte("healthy-cred")))

	report, err := MigrateFactorsToTenants(context.Background(), h.shared, h.res, owners, discardLogger())
	var refused *FactorMigrationRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("want *FactorMigrationRefusedError, got %T: %v", err, err)
	}
	if errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatal("the sealed destination was reported as a run failure")
	}

	// The run finished, and the reachable record was placed.
	if report.Migrated != 1 || len(report.Refusals) != 1 {
		t.Fatalf("report = %+v, want migrated 1 refused 1", report)
	}
	r := refused.Refusals[0]
	if !errors.Is(r.Err, ErrFactorOwnerTenantUnreachable) {
		t.Fatalf("reason = %v, want ErrFactorOwnerTenantUnreachable", r.Err)
	}
	if !r.Transient || !refused.Transient() {
		t.Fatalf("an unreachable destination must be classified transient: %+v", r)
	}
	if r.FactorID != "sealed-owned" || r.UserID != 900 {
		t.Fatalf("the refusal does not name the record: %+v", r)
	}

	// Refused, not lost.
	if v, gErr := h.shared.Get(context.Background(), primaryKey("sealed-owned")); gErr != nil || len(v) == 0 {
		t.Fatal("the refused record was removed from the legacy keyspace")
	}
}

// TestRoutedServiceServesEveryOtherTenantWhenOneIsUnreachable is the same
// scenario through the service every transport holds: a healthy tenant must
// resolve its own credentials while another tenant's store is unreachable.
func TestRoutedServiceServesEveryOtherTenantWhenOneIsUnreachable(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	sealed := sealedTenant(t, h, "sealedco")
	owners := ownersFor(t, h)
	legacyClaimUser(t, h, 900, sealed)
	claimUser(t, owners, 1, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("sealed-owned", 900, []byte("sealed-cred")))
	writeLegacyFactor(t, h.shared, mtlsFactor("healthy", 1, []byte("healthy-cred")))

	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{
		Resolver: h.res, LegacyStore: h.shared, Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}

	got, err := svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("healthy-cred"))
	if err != nil {
		t.Fatalf("a healthy tenant was taken down by another tenant's unreachable store: %v", err)
	}
	if got.ID != "healthy" {
		t.Fatalf("acme resolved %q, want healthy", got.ID)
	}

	// A tenant with nothing to migrate is served too, and is not told about
	// somebody else's barrier.
	if err := svc.Add(ctxFor("globex"), 2, mtlsFactor("globex-factor", 2, []byte("globex-cred"))); err != nil {
		t.Fatalf("an unrelated tenant could not enrol: %v", err)
	}
	if _, err := svc.LookupByCredentialKey(ctxFor("globex"), auth.AuthFactorMTLS, []byte("globex-cred")); err != nil {
		t.Fatalf("an unrelated tenant could not resolve: %v", err)
	}

	// The sealed tenant's own call still fails closed — that is its state, and
	// it is the only caller entitled to hear about it.
	if _, err := svc.LookupByCredentialKey(ctxFor(sealed), auth.AuthFactorMTLS, []byte("sealed-cred")); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("the unreachable tenant's own call = %v, want tenant.ErrTenantSealed", err)
	}
}

// TestRoutedServiceRetriesAfterATransientRefusal asserts a transient refusal
// does NOT mark the migration done: once the destination becomes reachable, a
// later call places the record.
//
// Without this the resumability the migration documents would be false —
// a barrier sealed for ten minutes, or key delivery that had not yet reached
// this node, would strand the record for the life of the process.
func TestRoutedServiceRetriesAfterATransientRefusal(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	sealed := sealedTenant(t, h, "sealedco")
	legacyClaimUser(t, h, 900, sealed)
	writeLegacyFactor(t, h.shared, mtlsFactor("sealed-owned", 900, []byte("sealed-cred")))

	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{
		Resolver: h.res, LegacyStore: h.shared, Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}

	// First call: the record cannot be placed, and the service still answers.
	if _, err := svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("absent")); err == nil {
		t.Fatal("expected a not-found for a credential nobody enrolled")
	}
	if v, gErr := h.shared.Get(context.Background(), primaryKey("sealed-owned")); gErr != nil || len(v) == 0 {
		t.Fatal("the record was moved while its tenant was unreachable")
	}

	// The tenant becomes reachable. The production resolver reads the tenant's
	// isolation on every call rather than caching the decision, so changing it
	// is enough — no double stands in for the transition. The tenant service
	// refuses an isolation change it cannot verify is safe, so it is told the
	// tenant holds no tenant-keyspace data -- true here: its only record is
	// the legacy factor, which lives in the shared keyspace.
	w, ok := h.tenants.(tenant.IsolationChangeWiring)
	if !ok {
		t.Fatal("the tenant service does not accept a data probe")
	}
	w.SetTenantDataProbe(noTenantData{})
	if _, uErr := h.tenants.UpdateTenant(context.Background(), sealed,
		tenant.TenantPatch{IsolationType: tenant.IsolationPrefix}); uErr != nil {
		t.Fatalf("UpdateTenant: %v", uErr)
	}
	if _, rErr := h.res.Resolve(context.Background(), sealed); rErr != nil {
		t.Fatalf("the tenant is still unreachable after the transition: %v", rErr)
	}
	if _, err := svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("absent")); err == nil {
		t.Fatal("expected a not-found for a credential nobody enrolled")
	}
	moved, err := h.shared.Get(context.Background(), tenant.IdentityNamespace(sealed)+primaryKey("sealed-owned"))
	if err != nil || len(moved) == 0 {
		t.Fatalf("the record was not placed after its tenant became reachable (err=%v)", err)
	}
	if v, gErr := h.shared.Get(context.Background(), primaryKey("sealed-owned")); gErr == nil && len(v) > 0 {
		t.Fatal("the record was copied rather than moved")
	}
}

// TestRoutedServiceLatchesOnATerminalRefusal asserts the other half of the
// distinction: a refusal nothing can resolve consumes the one-shot, so the
// legacy keyspace is not re-scanned for ever on every factor call.
func TestRoutedServiceLatchesOnATerminalRefusal(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	owners := ownersFor(t, h)
	claimUser(t, owners, 1, "acme")
	writeLegacyFactor(t, h.shared, mtlsFactor("placeable", 1, []byte("good-cred")))
	writeLegacyFactor(t, h.shared, mtlsFactor("orphan", 4242, []byte("orphan-cred")))

	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{
		Resolver: h.res, LegacyStore: h.shared, Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}
	if _, err := svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("good-cred")); err != nil {
		t.Fatalf("first call: %v", err)
	}

	// Claiming the orphan's owner now would let a re-run place it. The
	// migration has latched, so it must not.
	claimUser(t, owners, 4242, "acme")
	if _, err := svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, []byte("orphan-cred")); err == nil {
		t.Fatal("a terminal refusal did not consume the one-shot; the legacy keyspace is re-scanned for ever")
	}
}

// TestRefusalClassificationCoversEveryReason asserts every refusal reason is
// classified, because an unlisted one would take a default and defaulting wrong
// either strands a record for ever or re-scans the keyspace for ever.
func TestRefusalClassificationCoversEveryReason(t *testing.T) {
	for reason, wantTransient := range map[error]bool{
		ErrFactorOwnerUnindexed:         false,
		ErrFactorOwnerAbsent:            false,
		ErrFactorRecordUnreadable:       false,
		ErrFactorOwnerTenantUnreachable: true,
	} {
		got, ok := refusalIsTransient[reason]
		if !ok {
			t.Errorf("%v is not classified", reason)
			continue
		}
		if got != wantTransient {
			t.Errorf("%v classified transient=%v, want %v", reason, got, wantTransient)
		}
		if r := newRefusal("k", "f", 1, reason); r.Transient != wantTransient {
			t.Errorf("newRefusal(%v).Transient = %v, want %v", reason, r.Transient, wantTransient)
		}
	}
	if n := len(refusalIsTransient); n != 4 {
		t.Errorf("refusalIsTransient holds %d reasons; a new one must be classified here too", n)
	}
	empty := &FactorMigrationRefusedError{}
	if empty.Transient() {
		t.Error("an error with no refusals reported transient")
	}
}

// noTenantData is a tenant.TenantDataProbe reporting every tenant empty.
type noTenantData struct{}

func (noTenantData) TenantHasData(context.Context, string) (bool, error) { return false, nil }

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
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
