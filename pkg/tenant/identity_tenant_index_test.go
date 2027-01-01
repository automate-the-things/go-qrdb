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
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// scanRecordingStore is the shared store under the real resolver. It records
// every prefix a Scan or List reads, so a test can tell which identity keys a
// teardown looked at.
type scanRecordingStore struct {
	*kvstoretest.GuardedMemoryStore
	mu       sync.Mutex
	prefixes []string
}

func (s *scanRecordingStore) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	s.record(prefix)
	return s.MemoryKVStore.Scan(ctx, prefix, fn)
}

func (s *scanRecordingStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.record(prefix)
	return s.MemoryKVStore.List(ctx, prefix)
}

func (s *scanRecordingStore) record(prefix string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prefixes = append(s.prefixes, prefix)
}

// identityReads returns, and forgets, the prefixes read in the identity
// index since the last call.
func (s *scanRecordingStore) identityReads() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, p := range s.prefixes {
		if strings.Contains(p, "identity_idx/") {
			out = append(out, p)
		}
	}
	s.prefixes = nil
	return out
}

// isolatedLocator says tenant iso lives in its home store and defers every
// other tenant to the resolver's own answer.
type isolatedLocator struct {
	inner HomeLocator
	iso   string
}

func (l isolatedLocator) InHome(ctx context.Context, tenantID string) (bool, error) {
	if tenantID == l.iso {
		return true, nil
	}
	return l.inner.InHome(ctx, tenantID)
}

type tenantIndexFixture struct {
	svc    identityTeardownService
	shared *scanRecordingStore
	index  *kvIdentityIndex
	store  kvstore.AtomicKVStore
}

// newTenantIndexFixture wires the index lifecycle wires: the real store
// resolver over one shared store, the resolved index as the teardown's
// releaser. acme, acme2 and other are prefix tenants holding claims; iso is
// an isolated tenant.
func newTenantIndexFixture(t *testing.T, ctx context.Context, svc identityTeardownService) *tenantIndexFixture {
	t.Helper()
	shared := &scanRecordingStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	resolver, err := NewStoreResolver(shared, nil, svc)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	kv := index.(*kvIdentityIndex)
	if kv.home == nil {
		t.Fatalf("the resolved index has no home locator")
	}
	kv.home = isolatedLocator{inner: kv.home, iso: "iso"}
	counter, err := NewIdentityCounter(resolver)
	if err != nil {
		t.Fatalf("NewIdentityCounter: %v", err)
	}
	svc.SetIdentityReleaser(kv)
	svc.SetIdentityCounter(counter)
	store, err := kv.store(ctx)
	if err != nil {
		t.Fatalf("index store: %v", err)
	}
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		t.Fatalf("the index store is not atomic")
	}
	f := &tenantIndexFixture{svc: svc, shared: shared, index: kv, store: atomicStore}

	seed := func(tenantID string, ids []seededIdentity) {
		if _, err := svc.CreateTenant(ctx, tenantID, tenantID, IsolationPrefix, testFirstAdmin()); err != nil {
			t.Fatalf("CreateTenant %s: %v", tenantID, err)
		}
		for _, s := range ids {
			if _, err := kv.Record(ctx, s.kind, s.id, tenantID); err != nil {
				t.Fatalf("Record %s/%s for %s: %v", s.kind, s.id, tenantID, err)
			}
		}
	}
	seed("acme", deletedTenantIdentities)
	for tenantID, ids := range keptIdentities {
		seed(tenantID, ids)
	}
	return f
}

// entry reads tenantID's entry for id; "" when absent.
func (f *tenantIndexFixture) entry(t *testing.T, ctx context.Context, tenantID string, kind IdentityKind, id string) string {
	t.Helper()
	v, err := f.store.Get(ctx, identityTenantEntryKey(tenantID, kind, id))
	if err != nil {
		t.Fatalf("Get entry %s/%s/%s: %v", tenantID, kind, id, err)
	}
	return string(v)
}

// identityKeys snapshots every claim and entry in the index. The teardown
// fences are left out: every RemoveTenantClaims moves its tenant's fence by
// design (go-qrdb#1786).
func (f *tenantIndexFixture) identityKeys(t *testing.T, ctx context.Context) map[string]string {
	t.Helper()
	out := map[string]string{}
	if err := f.store.Scan(ctx, kvstore.ReservedPrefixSystem+"identity_idx/", func(k string, v []byte) error {
		if strings.HasPrefix(k, identityFenceKeyPrefix) {
			return nil
		}
		out[k] = string(v)
		return nil
	}); err != nil {
		t.Fatalf("Scan identity index: %v", err)
	}
	return out
}

// assertEntriesOf reports whether every one of tenantID's entries is absent
// (want false) or present beside the claim it names (want true).
func (f *tenantIndexFixture) assertEntriesOf(t *testing.T, ctx context.Context, tenantID string, ids []seededIdentity, want bool) {
	t.Helper()
	for _, s := range ids {
		entry := f.entry(t, ctx, tenantID, s.kind, s.id)
		claim, held, err := f.index.Lookup(ctx, s.kind, s.id)
		if err != nil {
			t.Fatalf("Lookup %s/%s: %v", s.kind, s.id, err)
		}
		switch {
		case want && (!held || claim.Tenant != tenantID || entry != claim.Token):
			t.Fatalf("%s's %s %s: claim=%+v held=%v entry=%q, want claim and entry intact", tenantID, s.kind, s.id, claim, held, entry)
		case !want && (held || entry != ""):
			t.Fatalf("%s's %s %s: claim=%+v held=%v entry=%q, want both gone", tenantID, s.kind, s.id, claim, held, entry)
		}
	}
}

// TestDeleteTenant_RemovesClaimsByTenantIndexWithoutScanningOthers: a delete
// reads only the deleted tenant's entries and removes its claims, the
// prefix-colliding acme2 keeps everything, a second removal changes nothing,
// and neither an isolated tenant nor the system tenant writes an entry
// (go-qrdb#1787). Standalone and raft (ruling 1350).
func TestDeleteTenant_RemovesClaimsByTenantIndexWithoutScanningOthers(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTenantIndexFixture(t, ctx, build(t))
			f.assertEntriesOf(t, ctx, "acme", deletedTenantIdentities, true)
			_ = f.shared.identityReads()

			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}
			own := identityTenantEntriesPrefix("acme")
			reads := f.shared.identityReads()
			if len(reads) == 0 {
				t.Fatalf("the delete read no tenant entries")
			}
			for _, p := range reads {
				if !strings.HasSuffix(p, own) {
					t.Fatalf("the delete read identity prefix %q, want only %q", p, own)
				}
			}
			f.assertEntriesOf(t, ctx, "acme", deletedTenantIdentities, false)
			for tenantID, ids := range keptIdentities {
				f.assertEntriesOf(t, ctx, tenantID, ids, true)
			}

			// Resumable and idempotent: a second pass finds nothing to do.
			before := f.identityKeys(t, ctx)
			_ = f.shared.identityReads()
			if err := f.index.RemoveTenantClaims(ctx, "acme"); err != nil {
				t.Fatalf("second RemoveTenantClaims: %v", err)
			}
			for _, p := range f.shared.identityReads() {
				if !strings.HasSuffix(p, own) {
					t.Fatalf("the second pass read identity prefix %q, want only %q", p, own)
				}
			}
			if after := f.identityKeys(t, ctx); !reflect.DeepEqual(before, after) {
				t.Fatalf("second RemoveTenantClaims changed the index:\nbefore %v\nafter  %v", before, after)
			}

			// An isolated tenant takes no claim and so writes no entry.
			if token, err := f.index.Record(ctx, IdentityUser, "1501", "iso"); err != nil || token != "" {
				t.Fatalf("Record for an isolated tenant = %q, %v; want no claim", token, err)
			}
			if entry := f.entry(t, ctx, "iso", IdentityUser, "1501"); entry != "" {
				t.Fatalf("an isolated tenant wrote entry %q", entry)
			}

			// The system tenant, never deleted, claims without an entry.
			if _, err := f.index.Record(ctx, IdentityUser, "1601", tenantid.System); err != nil {
				t.Fatalf("Record for the system tenant: %v", err)
			}
			for k := range f.identityKeys(t, ctx) {
				if strings.HasPrefix(k, identityTenantEntriesPrefix(tenantid.System)) || strings.HasPrefix(k, identityTenantEntriesPrefix("iso")) {
					t.Fatalf("entry %q written for the system or an isolated tenant", k)
				}
			}
		})
	}
}

// newPlainIdentityIndex is an index over its own atomic store, returned with
// the store so a test can read and write its keys directly.
func newPlainIdentityIndex(t *testing.T) (*kvIdentityIndex, kvstore.AtomicKVStore) {
	t.Helper()
	index, faults := newFaultableIdentityIndex(t)
	return index.(*kvIdentityIndex), faults.AtomicKVStore
}

func getString(t *testing.T, ctx context.Context, store kvstore.KVStore, key string) string {
	t.Helper()
	v, err := store.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	return string(v)
}

func TestRecord_WritesClaimAndTenantEntryTogether(t *testing.T) {
	ctx := context.Background()
	index, store := newPlainIdentityIndex(t)

	token, err := index.Record(ctx, IdentityUser, "u-1", "acme")
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if got := getString(t, ctx, store, identityIndexKey(IdentityUser, "u-1")); got != token {
		t.Fatalf("claim = %q, want %q", got, token)
	}
	if got := getString(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-1")); got != token {
		t.Fatalf("entry = %q, want the claim's token %q", got, token)
	}

	// A refused claim changes neither the holder's claim nor its entry.
	var conflict *IdentityClaimConflictError
	if _, err := index.Record(ctx, IdentityUser, "u-1", "beta"); !errors.As(err, &conflict) {
		t.Fatalf("Record of a held id = %v, want a conflict", err)
	}
	if got := getString(t, ctx, store, identityIndexKey(IdentityUser, "u-1")); got != token {
		t.Fatalf("claim after a refused Record = %q, want %q", got, token)
	}
	if got := getString(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-1")); got != token {
		t.Fatalf("acme's entry after a refused Record = %q, want %q", got, token)
	}
	// The refused tenant has no entry either: the claim and the entry are one
	// guarded batch, so a refused claim writes nothing (go-qrdb#1787).
	if got := getString(t, ctx, store, identityTenantEntryKey("beta", IdentityUser, "u-1")); got != "" {
		t.Fatalf("beta's entry after its refused Record = %q, want none", got)
	}
	// The holder's own re-Record is refused too, and leaves the entry naming
	// the claim it holds, not the token the refused call minted.
	if _, err := index.Record(ctx, IdentityUser, "u-1", "acme"); !errors.As(err, &conflict) {
		t.Fatalf("re-Record by the holder = %v, want a conflict", err)
	}
	if got := getString(t, ctx, store, identityIndexKey(IdentityUser, "u-1")); got != token {
		t.Fatalf("claim after the holder's refused re-Record = %q, want %q", got, token)
	}
	if got := getString(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-1")); got != token {
		t.Fatalf("acme's entry after its refused re-Record = %q, want the winner's token %q", got, token)
	}

	// The system tenant's claim has no entry.
	if _, err := index.Record(ctx, IdentityRole, "r-1", tenantid.System); err != nil {
		t.Fatalf("Record for the system tenant: %v", err)
	}
	if got := getString(t, ctx, store, identityTenantEntryKey(tenantid.System, IdentityRole, "r-1")); got != "" {
		t.Fatalf("system tenant entry = %q, want none", got)
	}

	// Forget removes the claim and its entry.
	if err := index.Forget(ctx, IdentityUser, "u-1", token); err != nil {
		t.Fatalf("Forget: %v", err)
	}
	if got := getString(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-1")); got != "" {
		t.Fatalf("entry after Forget = %q, want none", got)
	}
}

// claimGateStore holds every write of claimKey at a gate until the test
// releases it, in arrival order, so two Records of one id can be interleaved
// exactly.
type claimGateStore struct {
	*kvstoretest.GuardedMemoryStore
	claimKey string
	mu       sync.Mutex
	n        int
	arrived  chan int
	release  []chan struct{}
}

func (s *claimGateStore) gate(key string) {
	if key != s.claimKey {
		return
	}
	s.mu.Lock()
	i := s.n
	s.n++
	s.mu.Unlock()
	if i >= len(s.release) {
		return
	}
	s.arrived <- i
	<-s.release[i]
}

func (s *claimGateStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	s.gate(key)
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

func (s *claimGateStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	for _, w := range writes {
		if w.Key == s.claimKey {
			s.gate(w.Key)
			break
		}
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// Two Records of one id in one tenant, interleaved with the winner's Forget:
// every Record that succeeds has its per-tenant entry, naming its own token.
// Written as an entry and then a claim, the loser's entry write lands between
// the winner's two writes and overwrites the winner's entry, so the winner
// holds a claim no teardown can find (go-qrdb#1787).
func TestRecord_RacingRecordsEachKeepTheirEntry(t *testing.T) {
	ctx := context.Background()
	const id = "u-race"
	store := &claimGateStore{
		GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(),
		claimKey:           identityIndexKey(IdentityUser, id),
		arrived:            make(chan int, 2),
		release:            []chan struct{}{make(chan struct{}), make(chan struct{})},
	}
	index, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	type result struct {
		token string
		err   error
	}
	record := func(out chan<- result) {
		token, err := index.Record(ctx, IdentityUser, id, "acme")
		out <- result{token: token, err: err}
	}
	first, second := make(chan result, 1), make(chan result, 1)
	go record(first)
	if i := <-store.arrived; i != 0 {
		t.Fatalf("first Record arrived at gate %d", i)
	}
	go record(second)
	if i := <-store.arrived; i != 1 {
		t.Fatalf("second Record arrived at gate %d", i)
	}
	entry := identityTenantEntryKey("acme", IdentityUser, id)

	close(store.release[0])
	won := <-first
	if won.err != nil {
		close(store.release[1])
		<-second
		t.Fatalf("first Record: %v", won.err)
	}
	if got := getString(t, ctx, store, store.claimKey); got != won.token {
		t.Fatalf("claim = %q, want the first Record's token %q", got, won.token)
	}
	if got := getString(t, ctx, store, entry); got != won.token {
		close(store.release[1])
		<-second
		t.Fatalf("the first Record won its claim but its entry is %q, want %q", got, won.token)
	}

	// The winner's release, while the second Record waits at the gate.
	if err := index.Forget(ctx, IdentityUser, id, won.token); err != nil {
		t.Fatalf("Forget: %v", err)
	}
	if got := getString(t, ctx, store, entry); got != "" {
		t.Fatalf("entry after Forget = %q, want none", got)
	}

	close(store.release[1])
	late := <-second
	if late.err != nil {
		t.Fatalf("second Record after the release: %v", late.err)
	}
	if got := getString(t, ctx, store, store.claimKey); got != late.token {
		t.Fatalf("claim = %q, want the second Record's token %q", got, late.token)
	}
	if got := getString(t, ctx, store, entry); got != late.token {
		t.Fatalf("the second Record won its claim but its entry is %q, want %q", got, late.token)
	}
}

// resolveOnlyResolver resolves every tenant to one store and is not a
// HomeLocator.
type resolveOnlyResolver struct{ store kvstore.KVStore }

func (r resolveOnlyResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return r.store, nil
}

// An index over a resolver that is not a HomeLocator cannot write the
// per-tenant entry a deletable tenant's claim needs, but it can serve lookups:
// NewResolvedIdentityIndex builds it, and only Record and PrepareClaim refuse
// a deletable tenant, writing nothing (go-qrdb#1787). The system tenant takes
// no entry and is served.
func TestResolvedIdentityIndex_WithoutHomeLocatorRefusesOnlyEntryWrites(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	index, err := NewResolvedIdentityIndex(resolveOnlyResolver{store: store})
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v; a resolver that is not a HomeLocator still builds an index", err)
	}
	// The system tenant takes no entry: its claim is written and read back.
	if _, err := index.Record(ctx, IdentityUser, "sys-1", tenantid.System); err != nil {
		t.Fatalf("Record for the system tenant: %v", err)
	}
	if claim, held, err := index.Lookup(ctx, IdentityUser, "sys-1"); err != nil || !held || claim.Tenant != tenantid.System {
		t.Fatalf("Lookup = %+v held=%v err=%v, want the system tenant's claim", claim, held, err)
	}
	before, err := store.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	// A deletable tenant's claim and entry are refused, and write nothing.
	if _, err := index.Record(ctx, IdentityUser, "u-1", "acme"); !errors.Is(err, ErrIdentityIndexNoHomeLocator) {
		t.Fatalf("Record for acme = %v, want ErrIdentityIndexNoHomeLocator", err)
	}
	if _, _, err := index.PrepareClaim(IdentityUser, "u-2", "acme"); !errors.Is(err, ErrIdentityIndexNoHomeLocator) {
		t.Fatalf("PrepareClaim for acme = %v, want ErrIdentityIndexNoHomeLocator", err)
	}
	after, err := store.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("a refused write changed the store:\nbefore %v\nafter  %v", before, after)
	}
}

// An entry with no claim behind it -- a create that stopped between the two
// writes -- routes nothing, blocks no create, and is removed with its
// tenant.
func TestForget_OrphanEntryIsHarmless(t *testing.T) {
	ctx := context.Background()
	index, store := newPlainIdentityIndex(t)
	orphan := identityTenantEntryKey("acme", IdentityUser, "u-1")
	if err := store.Put(ctx, orphan, []byte("acme\x00stale")); err != nil {
		t.Fatalf("seed orphan entry: %v", err)
	}
	if _, held, err := index.Lookup(ctx, IdentityUser, "u-1"); err != nil || held {
		t.Fatalf("Lookup with only an orphan entry: held=%v err=%v, want no claim", held, err)
	}
	// Forget of a claim already gone completes without error.
	if err := index.Forget(ctx, IdentityUser, "u-1", "acme\x00other"); err != nil {
		t.Fatalf("Forget with only an orphan entry: %v", err)
	}
	if got := getString(t, ctx, store, orphan); got == "" {
		t.Fatalf("Forget removed an entry its token does not name")
	}
	// Another tenant claims the id freely.
	beta, err := index.Record(ctx, IdentityUser, "u-1", "beta")
	if err != nil {
		t.Fatalf("Record over an orphan entry: %v", err)
	}
	if err := index.RemoveTenantClaims(ctx, "acme"); err != nil {
		t.Fatalf("RemoveTenantClaims: %v", err)
	}
	if got := getString(t, ctx, store, orphan); got != "" {
		t.Fatalf("orphan entry survived its tenant's removal: %q", got)
	}
	if claim, held, _ := index.Lookup(ctx, IdentityUser, "u-1"); !held || claim.Token != beta {
		t.Fatalf("beta's claim = %+v held=%v, want kept", claim, held)
	}
}

// A claim released (but whose entry was not, a stop between the two
// deletes) and then taken by another tenant stays with that tenant when the
// first tenant's claims are removed.
func TestRemoveTenantClaims_LeavesAClaimAnotherTenantNowHolds(t *testing.T) {
	ctx := context.Background()
	index, store := newPlainIdentityIndex(t)
	acme, err := index.Record(ctx, IdentityRole, "r-1", "acme")
	if err != nil {
		t.Fatalf("Record acme: %v", err)
	}
	if ok, err := store.CompareAndDelete(ctx, identityIndexKey(IdentityRole, "r-1"), []byte(acme)); err != nil || !ok {
		t.Fatalf("release acme's claim: %v %v", ok, err)
	}
	beta, err := index.Record(ctx, IdentityRole, "r-1", "beta")
	if err != nil {
		t.Fatalf("Record beta: %v", err)
	}
	if err := index.RemoveTenantClaims(ctx, "acme"); err != nil {
		t.Fatalf("RemoveTenantClaims: %v", err)
	}
	if claim, held, _ := index.Lookup(ctx, IdentityRole, "r-1"); !held || claim.Token != beta {
		t.Fatalf("claim after removing acme's = %+v held=%v, want beta's", claim, held)
	}
	if got := getString(t, ctx, store, identityTenantEntryKey("beta", IdentityRole, "r-1")); got != beta {
		t.Fatalf("beta's entry = %q, want %q", got, beta)
	}
	if got := getString(t, ctx, store, identityTenantEntryKey("acme", IdentityRole, "r-1")); got != "" {
		t.Fatalf("acme's entry survived its removal: %q", got)
	}
}
