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

package tenant

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The bootstrap path builds its index over a directly-confined store before
// any resolver exists; the routed services build theirs over the resolver.
// If those two composed different keys, a user created through one would be
// unroutable through the other — the same write-path/read-path divergence
// that IdentityNamespace exists to close, one layer up. This test writes with
// each and reads with the other.
func TestIdentityIndex_ResolvedAndDirectAgreeOnTheKey(t *testing.T) {
	shared, _, _, resolver := newResolverFixture(t)
	ctx := context.Background()

	confined, err := kvstore.NewNamespacedKVStore(shared, IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	direct, err := newLiveIdentityIndex(confined)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	routed, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}

	if _, err := direct.Record(ctx, IdentityUser, "42", "acme"); err != nil {
		t.Fatalf("direct Record: %v", err)
	}
	gotClaim, ok, err := routed.Lookup(ctx, IdentityUser, "42")
	if err != nil {
		t.Fatalf("routed Lookup: %v", err)
	}
	if !ok || gotClaim.Tenant != "acme" {
		t.Fatalf("routed Lookup = (%q, %v); an id recorded before the resolver "+
			"existed is unroutable through it, so the two sides key the index "+
			"differently", gotClaim.Tenant, ok)
	}

	if _, err := routed.Record(ctx, IdentityRole, "role-1", "globex"); err != nil {
		t.Fatalf("routed Record: %v", err)
	}
	gotClaim2, ok, err := direct.Lookup(ctx, IdentityRole, "role-1")
	if err != nil {
		t.Fatalf("direct Lookup: %v", err)
	}
	if !ok || gotClaim2.Tenant != "globex" {
		t.Fatalf("direct Lookup = (%q, %v), want (globex, true)", gotClaim2.Tenant, ok)
	}
}

// The entry must be reachable at exactly one physical key, inside the system
// tenant's identity namespace and outside pkg/placement's keyspace.
func TestIdentityIndex_PhysicalKeyAndPayload(t *testing.T) {
	shared, _, _, resolver := newResolverFixture(t)
	ctx := context.Background()

	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	if _, err := index.Record(ctx, IdentityUser, "77", "acme"); err != nil {
		t.Fatalf("Record: %v", err)
	}

	const want = "system/__sys:identity_idx/tenant/user/77"
	raw, err := shared.Get(ctx, want)
	if err != nil {
		t.Fatalf("Get(%q): %v", want, err)
	}
	if raw == nil {
		t.Fatalf("no entry at %q; the index is not in the system tenant's identity namespace", want)
	}
	// The payload is the tenant plus an opaque generation token, and nothing
	// else. The token is what lets a release tell one claim of an id from the
	// next; the tenant prefix is what lets Lookup answer routing questions
	// from the stored bytes alone.
	payload := string(raw)
	if !strings.HasPrefix(payload, "acme\x00") {
		t.Fatalf("entry payload = %q, want the tenant id %q followed by a token",
			payload, "acme")
	}
	if tenantFromClaimToken(payload) != "acme" {
		t.Fatalf("payload %q does not name tenant %q", payload, "acme")
	}
	// Still carries nothing ELSE: the entry lives outside every barrier.
	if strings.Contains(payload, "/") || strings.Count(payload, "\x00") != 1 {
		t.Fatalf("payload %q carries more than the tenant and its token", payload)
	}
	if old, oerr := shared.Get(ctx, "system/__sys:placement/user/77"); oerr == nil && old != nil {
		t.Fatal("the identity index wrote under __sys:placement/, which belongs to pkg/placement")
	}
}

// A strict tenant's ids are resolved in its own tenant, so it keeps no entry in
// the system shard: Record takes no claim and writes nothing, while a tenant
// that is not strict still claims at the physical key.
func TestIdentityIndex_IsolatedTenantTakesNoClaim(t *testing.T) {
	shared, svc, _, resolver := newResolverFixture(t)
	ctx := context.Background()
	putTenant(t, svc, "vault", IsolationRaft, TenantIsolationPolicyStrict)
	putTenant(t, svc, "loose", IsolationBarrier, TenantIsolationPolicyInherit)
	putTenant(t, svc, "shared", IsolationPrefix, TenantIsolationPolicyInherit)

	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	for _, tenantID := range []string{"vault", "loose"} {
		for _, kind := range []IdentityKind{IdentityUser, IdentityRole} {
			id := tenantID + "-id"
			token, err := index.Record(ctx, kind, id, tenantID)
			if err != nil {
				t.Fatalf("Record(%s, %s): %v", kind, tenantID, err)
			}
			if token != "" {
				t.Fatalf("Record(%s, %s) token = %q, want none", kind, tenantID, token)
			}
			key := "system/__sys:identity_idx/tenant/" + string(kind) + "/" + id
			if raw, gerr := shared.Get(ctx, key); gerr != nil || raw != nil {
				t.Fatalf("system store at %q = (%q, %v), want no entry for an isolated tenant", key, raw, gerr)
			}
			if _, held, lerr := index.Lookup(ctx, kind, id); lerr != nil || held {
				t.Fatalf("Lookup(%s, %s) = (%v, %v), want unheld", kind, id, held, lerr)
			}
		}
	}

	if _, err := index.Record(ctx, IdentityUser, "shared-id", "shared"); err != nil {
		t.Fatalf("Record(shared): %v", err)
	}
	if raw, err := shared.Get(ctx, "system/__sys:identity_idx/tenant/user/shared-id"); err != nil || raw == nil {
		t.Fatalf("shared tenant's claim = (%q, %v), want an entry", raw, err)
	}
}

// When whether a tenant is homed cannot be answered, the claim is refused
// rather than taken: taking it would put an isolated tenant's id in the
// system shard, and skipping it would drop a shared tenant's capture defence.
func TestIdentityIndex_UnanswerableHomeRefusesTheClaim(t *testing.T) {
	_, svc, reg, _ := newResolverFixture(t)
	readErr := errors.New("registry unreadable")
	shared := newMemKVStore()
	resolver, err := NewStoreResolver(shared, reg, &getTenantFailingService{TenantService: svc, err: readErr})
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}

	_, err = index.Record(context.Background(), IdentityUser, "5", "loose")
	var ierr *IdentityIndexError
	if !errors.As(err, &ierr) || !errors.Is(err, readErr) {
		t.Fatalf("Record = %v, want an *IdentityIndexError wrapping the read error", err)
	}
	if len(shared.data) != 0 {
		t.Fatalf("a refused claim wrote %d keys", len(shared.data))
	}
}

// A user id and a role id that happen to be equal must not resolve each
// other: the kind is a key segment, not a comment.
func TestIdentityIndex_KindsAreDisjoint(t *testing.T) {
	_, _, _, resolver := newResolverFixture(t)
	ctx := context.Background()
	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}

	if _, err := index.Record(ctx, IdentityUser, "shared-id", "acme"); err != nil {
		t.Fatalf("Record(user): %v", err)
	}
	if _, err := index.Record(ctx, IdentityRole, "shared-id", "globex"); err != nil {
		t.Fatalf("Record(role): %v", err)
	}

	gotUserClaim, _, err := index.Lookup(ctx, IdentityUser, "shared-id")
	if err != nil {
		t.Fatalf("Lookup(user): %v", err)
	}
	gotRoleClaim, _, err := index.Lookup(ctx, IdentityRole, "shared-id")
	if err != nil {
		t.Fatalf("Lookup(role): %v", err)
	}
	if gotUserClaim.Tenant != "acme" || gotRoleClaim.Tenant != "globex" {
		t.Fatalf("user=%q role=%q; the two families overwrote each other", gotUserClaim.Tenant, gotRoleClaim.Tenant)
	}
}

// "" and tenantid.System are the same tenant. Storing them as two different
// values would route the same id two different ways depending on which call
// wrote it — the split brain #41 already had to fix once in the namespace.
func TestIdentityIndex_EmptyTenantCanonicalizes(t *testing.T) {
	_, _, _, resolver := newResolverFixture(t)
	ctx := context.Background()
	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}

	if _, err := index.Record(ctx, IdentityUser, "1", ""); err != nil {
		t.Fatalf("Record: %v", err)
	}
	gotClaim, ok, err := index.Lookup(ctx, IdentityUser, "1")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !ok || gotClaim.Tenant != tenantid.System {
		t.Fatalf("Lookup = (%q, %v), want (%q, true)", gotClaim.Tenant, ok, tenantid.System)
	}

	// The discriminating assertion: a claim taken as "" is STORED under
	// tenantid.System, so Lookup reports the canonical tenant and the token it
	// returns releases it. Without canonicalization the stored tenant would be
	// "" and the two spellings would be different holders.
	if gotClaim.Tenant != tenantid.System {
		t.Fatalf("claim taken as \"\" names tenant %q, want %q",
			gotClaim.Tenant, tenantid.System)
	}
	if err := index.Forget(ctx, IdentityUser, "1", gotClaim.Token); err != nil {
		t.Fatalf("Forget with the claim's own token: %v", err)
	}
	if _, ok, lerr := index.Lookup(ctx, IdentityUser, "1"); lerr != nil || ok {
		t.Fatalf("claim after release = (ok=%v, err=%v), want released", ok, lerr)
	}

	// And the mirror image: taken as tenantid.System, it is the same holder.
	tok, rerr := index.Record(ctx, IdentityUser, "2", tenantid.System)
	if rerr != nil {
		t.Fatalf("Record(%q): %v", tenantid.System, rerr)
	}
	claim2, ok2, lerr2 := index.Lookup(ctx, IdentityUser, "2")
	if lerr2 != nil || !ok2 || claim2.Tenant != tenantid.System {
		t.Fatalf("claim = (%q, %v, %v), want the canonical system tenant",
			claim2.Tenant, ok2, lerr2)
	}
	if err := index.Forget(ctx, IdentityUser, "2", tok); err != nil {
		t.Fatalf("Forget(%q): %v", tenantid.System, err)
	}
}

// Forget releases only a claim the named tenant holds. Otherwise one tenant's
// delete path could free an id another tenant holds and put it up for capture.
//
// The routers cannot currently reach this path — a delete loads the record
// from the caller's own store first, so a non-holder never gets as far as
// Forget — which is exactly why the guard is asserted HERE, at the index,
// rather than through a router test that would pass with the guard removed.
func TestIdentityIndex_ForgetRefusesANonHolder(t *testing.T) {
	_, _, _, resolver := newResolverFixture(t)
	ctx := context.Background()
	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	token, rerr := index.Record(ctx, IdentityRole, "held", "acme")
	if rerr != nil {
		t.Fatalf("Record: %v", rerr)
	}

	// A release naming ANY token but the stored one is refused. That covers a
	// foreign tenant's release and a stale generation of this tenant's own
	// alike: what matters is that the token does not identify the claim that
	// is actually there.
	var stale *IdentityClaimStaleError
	if err := index.Forget(ctx, IdentityRole, "held", token+"-not-this-one"); !errors.As(err, &stale) {
		t.Fatalf("release with a wrong token = %v, want *IdentityClaimStaleError", err)
	}
	claim, held, lerr := index.Lookup(ctx, IdentityRole, "held")
	if lerr != nil || !held || claim.Tenant != "acme" {
		t.Fatalf("after the refused release, claim = (%q, %v, %v); it was freed",
			claim.Tenant, held, lerr)
	}

	// The holder's own token still releases it.
	if err := index.Forget(ctx, IdentityRole, "held", token); err != nil {
		t.Fatalf("release with the claim's own token: %v", err)
	}
	if _, still, serr := index.Lookup(ctx, IdentityRole, "held"); serr != nil || still {
		t.Fatalf("claim after its holder released it = (ok=%v, err=%v)", still, serr)
	}
}

// The daemon's system store resolves PutIfAbsent inside the Raft state
// machine. Assert the index actually USES that path when it is available,
// rather than a read-then-write that two nodes could both pass.
func TestIdentityIndex_ClaimUsesCompareAndSetWhenAvailable(t *testing.T) {
	ctx := context.Background()
	// kvstore.MemoryKVStore offers compare-and-set, as every production
	// system store does (cmd/qrdbd's kvServiceAdapter and lifecycle's
	// kvStoreAdapter both resolve PutIfAbsent inside the state machine).
	backing, err := kvstore.NewNamespacedKVStore(
		kvstoretest.NewGuardedMemoryStore(), IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	atomicBacking, ok := backing.(kvstore.AtomicKVStore)
	if !ok {
		t.Fatal("a namespaced store over an atomic inner store must itself be atomic")
	}

	counting := &countingAtomicStore{KVStore: backing, atomic: atomicBacking}
	index, err := newLiveIdentityIndex(counting)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	if _, err := index.Record(ctx, IdentityUser, "cas", "acme"); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if counting.batches != 1 {
		t.Fatalf("Record used %d guarded batches, want 1: the claim and its "+
			"per-tenant entry are one PutAllIfAllUnchanged guarded on the claim "+
			"being absent, or a racing Record can win the claim without its entry", counting.batches)
	}
	if counting.putIfAbsent != 0 {
		t.Fatalf("Record used PutIfAbsent %d times; the claim is written by the guarded batch only", counting.putIfAbsent)
	}
	if counting.put != 0 {
		t.Fatalf("Record used an unconditional Put %d times on an atomic store", counting.put)
	}
}

// unreportedBatchStore offers every write a claim needs, guarded batch
// included, but no HasGuardedBatch: it cannot say whether its batch is
// atomic.
type unreportedBatchStore struct {
	kvstore.KVStore
	inner *kvstoretest.GuardedMemoryStore
}

func (s unreportedBatchStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return s.inner.PutIfAbsent(ctx, key, value)
}

func (s unreportedBatchStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return s.inner.CompareAndDelete(ctx, key, expected)
}

func (s unreportedBatchStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return s.inner.CompareAndSwap(ctx, key, expected, next)
}

func (s unreportedBatchStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.inner.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
}

func (s unreportedBatchStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.inner.PutAllIfAllUnchanged(ctx, guards, writes)
}

// deniedBatchStore reports that its guarded batch is not atomic, as a wrapper
// over a store with no batch does.
type deniedBatchStore struct{ unreportedBatchStore }

func (deniedBatchStore) HasGuardedBatch() bool { return false }

// Record fails closed on the guarded batch: a store that cannot report an
// atomic batch, or reports it has none, is refused for a deletable tenant and
// written nothing, since a claim without its entry would outlive the tenant
// (go-qrdb#1787). The system tenant's single-key claim still lands.
func TestIdentityIndex_ClaimRefusesAStoreThatDoesNotReportItsBatch(t *testing.T) {
	cases := map[string]func(*kvstoretest.GuardedMemoryStore) kvstore.KVStore{
		"no reporter": func(m *kvstoretest.GuardedMemoryStore) kvstore.KVStore {
			return unreportedBatchStore{KVStore: m, inner: m}
		},
		"reports false": func(m *kvstoretest.GuardedMemoryStore) kvstore.KVStore {
			return deniedBatchStore{unreportedBatchStore{KVStore: m, inner: m}}
		},
	}
	for name, wrap := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			mem := kvstoretest.NewGuardedMemoryStore()
			index, err := newLiveIdentityIndex(wrap(mem))
			if err != nil {
				t.Fatalf("NewIdentityIndex: %v", err)
			}
			if _, err := index.Record(ctx, IdentityUser, "u-1", "acme"); !errors.Is(err, ErrIdentityStoreNotAtomic) {
				t.Fatalf("Record = %v, want ErrIdentityStoreNotAtomic", err)
			}
			keys, err := mem.List(ctx, "")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if len(keys) != 0 {
				t.Fatalf("a refused claim wrote %v", keys)
			}
			if _, err := index.Record(ctx, IdentityUser, "u-2", tenantid.System); err != nil {
				t.Fatalf("Record for the system tenant: %v", err)
			}
		})
	}
}

// countingAtomicStore counts which write primitive the index reaches for.
type countingAtomicStore struct {
	kvstore.KVStore
	atomic      kvstore.AtomicKVStore
	put         int
	putIfAbsent int
	batches     int
}

// HasGuardedBatch reports the wrapped store's answer: Record refuses a
// deletable tenant's claim on a store that does not report an atomic batch.
func (s *countingAtomicStore) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(s.KVStore) }

func (c *countingAtomicStore) Put(ctx context.Context, key string, value []byte) error {
	c.put++
	return c.KVStore.Put(ctx, key, value)
}

// forwardGuardedBatch applies a guarded batch on the store a test wrapper
// wraps, which must offer one: Record refuses a store without it.
func forwardGuardedBatch(ctx context.Context, inner kvstore.KVStore, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	batch, ok := inner.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		return false, ErrIdentityStoreNotAtomic
	}
	return batch.PutAllIfAllUnchanged(ctx, guards, writes)
}

// PutAllIfAllUnchanged counts the guarded batch Record claims with.
func (c *countingAtomicStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	c.batches++
	return forwardGuardedBatch(ctx, c.KVStore, guards, writes)
}

// PutAllIfUnchanged is PutAllIfAllUnchanged with one guard.
func (c *countingAtomicStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return c.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (c *countingAtomicStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	c.putIfAbsent++
	return c.atomic.PutIfAbsent(ctx, key, value)
}

// CompareAndDelete mirrors PutIfAbsent's guard on the release side:
// it removes the key only when the stored value still equals expected.
func (c *countingAtomicStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return false, nil
}

func (c *countingAtomicStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return false, nil
}

// The conflict path has TWO implementations — the compare-and-set branch and
// the serial branch for stores without it — and the tests above exercise only
// the serial one, because every fixture store lacks CAS. The production
// system store HAS CAS, so this pins the branch that actually runs in the
// daemon.
func TestIdentityIndex_ClaimRefusesAForeignHolderOnAnAtomicStore(t *testing.T) {
	ctx := context.Background()
	backing, err := kvstore.NewNamespacedKVStore(
		kvstoretest.NewGuardedMemoryStore(), IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	if _, ok := backing.(kvstore.AtomicKVStore); !ok {
		t.Fatal("this test must run against an atomic store or it pins the wrong branch")
	}
	index, err := newLiveIdentityIndex(backing)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}

	const contested = "3f7c1a90-contested-role-uuid"
	if _, err := index.Record(ctx, IdentityRole, contested, "acme"); err != nil {
		t.Fatalf("first claim: %v", err)
	}

	_, err = index.Record(ctx, IdentityRole, contested, "globex")
	var conflict *IdentityClaimConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("foreign claim on an atomic store = %v, want *IdentityClaimConflictError", err)
	}
	// The holder's own re-claim is refused on this branch too: a claim
	// succeeds only for the call that created the entry.
	if _, err := index.Record(ctx, IdentityRole, contested, "acme"); !errors.As(err, &conflict) {
		t.Fatalf("re-claim by the holder on an atomic store = %v, want a conflict", err)
	}
	holderClaim, ok, lerr := index.Lookup(ctx, IdentityRole, contested)
	if lerr != nil || !ok || holderClaim.Tenant != "acme" {
		t.Fatalf("holderClaim.Tenant = (%q, %v, %v), want (acme, true, nil)", holderClaim.Tenant, ok, lerr)
	}
}

// Forget's holder guard likewise has to be pinned on the atomic store, since
// the release itself is unconditional there too.
func TestIdentityIndex_ForgetRefusesANonHolderOnAnAtomicStore(t *testing.T) {
	ctx := context.Background()
	backing, err := kvstore.NewNamespacedKVStore(
		kvstoretest.NewGuardedMemoryStore(), IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	index, err := newLiveIdentityIndex(backing)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	token, rerr := index.Record(ctx, IdentityRole, "held", "acme")
	if rerr != nil {
		t.Fatalf("Record: %v", rerr)
	}

	// A release naming ANY token but the stored one is refused. That covers a
	// foreign tenant's release and a stale generation of this tenant's own
	// alike: what matters is that the token does not identify the claim that
	// is actually there.
	var stale *IdentityClaimStaleError
	if err := index.Forget(ctx, IdentityRole, "held", token+"-not-this-one"); !errors.As(err, &stale) {
		t.Fatalf("release with a wrong token = %v, want *IdentityClaimStaleError", err)
	}
	claim, held, lerr := index.Lookup(ctx, IdentityRole, "held")
	if lerr != nil || !held || claim.Tenant != "acme" {
		t.Fatalf("after the refused release, claim = (%q, %v, %v); it was freed",
			claim.Tenant, held, lerr)
	}

	// The holder's own token still releases it.
	if err := index.Forget(ctx, IdentityRole, "held", token); err != nil {
		t.Fatalf("release with the claim's own token: %v", err)
	}
	if _, still, serr := index.Lookup(ctx, IdentityRole, "held"); serr != nil || still {
		t.Fatalf("claim after its holder released it = (ok=%v, err=%v)", still, serr)
	}
}

// interleavingStore runs a hook between a CompareAndDelete's guard and the
// underlying store's, so a competing claim can be landed in the exact window
// a read-compare-delete release would leave open.
type interleavingStore struct {
	kvstore.AtomicKVStore
	beforeCompareAndDelete func()
}

// HasGuardedBatch reports the wrapped store's answer: Record refuses a
// deletable tenant's claim on a store that does not report an atomic batch.
func (s *interleavingStore) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(s.AtomicKVStore) }

func (s *interleavingStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if s.beforeCompareAndDelete != nil {
		hook := s.beforeCompareAndDelete
		s.beforeCompareAndDelete = nil
		hook()
	}
	return s.AtomicKVStore.CompareAndDelete(ctx, key, expected)
}

// PutAllIfAllUnchanged forwards the guarded batch Record writes the claim and
// its per-tenant entry with (go-qrdb#1787).
func (s *interleavingStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return forwardGuardedBatch(ctx, s.AtomicKVStore, guards, writes)
}

// PutAllIfUnchanged is PutAllIfAllUnchanged with one guard.
func (s *interleavingStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return forwardGuardedBatch(ctx, s.AtomicKVStore, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (s *interleavingStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return false, nil
}

// THE ACCEPTANCE CASE for generation tokens: an ABA race the tenant alone
// cannot see.
//
// Two concurrent releases for tenant A both read the claim. The first
// succeeds. A concurrent create RE-USES the same caller-supplied id and
// writes a NEW claim — whose tenant is also A. A release guarded on the
// tenant would match that replacement and delete it, leaving a live record
// no by-id operation can reach. Guarded on the TOKEN, the stale releaser
// cannot match, and says so.
func TestIdentityIndex_AStaleReleaseCannotDeleteARecreatedClaim(t *testing.T) {
	ctx := context.Background()
	backing, err := kvstore.NewNamespacedKVStore(
		kvstoretest.NewGuardedMemoryStore(), IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	index, err := newLiveIdentityIndex(backing)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}

	const contested = "caller-supplied-role-id"

	// The first generation. Both releasers hold THIS token.
	firstToken, err := index.Record(ctx, IdentityRole, contested, "acme")
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}

	// Releaser #1 completes.
	if ferr := index.Forget(ctx, IdentityRole, contested, firstToken); ferr != nil {
		t.Fatalf("first release: %v", ferr)
	}

	// The same tenant re-creates the same id: a NEW generation, same tenant.
	secondToken, err := index.Record(ctx, IdentityRole, contested, "acme")
	if err != nil {
		t.Fatalf("re-create after release: %v", err)
	}
	if secondToken == firstToken {
		t.Fatal("the re-created claim re-used the first token; generations are " +
			"indistinguishable and the ABA race is still open")
	}

	// Releaser #2 finally runs, still holding the FIRST token.
	ferr := index.Forget(ctx, IdentityRole, contested, firstToken)
	var stale *IdentityClaimStaleError
	if !errors.As(ferr, &stale) {
		t.Fatalf("stale release = %v, want *IdentityClaimStaleError", ferr)
	}
	if stale.ID != contested || stale.Kind != IdentityRole {
		t.Fatalf("stale error = %+v, want it to name the %s claim on %q",
			stale, IdentityRole, contested)
	}

	// THE POINT: the new claim survives.
	claim, held, lerr := index.Lookup(ctx, IdentityRole, contested)
	if lerr != nil {
		t.Fatalf("Lookup: %v", lerr)
	}
	if !held {
		t.Fatal("the re-created claim was DELETED by a release that had read " +
			"the previous one — the record it belongs to is now unroutable by id")
	}
	if claim.Token != secondToken {
		t.Fatalf("surviving token = %q, want the re-created claim's %q",
			claim.Token, secondToken)
	}
}

// The read-fault rule applies to a delete guard exactly as it does to a
// conditional put's: a failed compare must refuse, never delete.
func TestIdentityIndex_AFailedGuardReadDoesNotRelease(t *testing.T) {
	ctx := context.Background()
	backing, err := kvstore.NewNamespacedKVStore(
		kvstoretest.NewGuardedMemoryStore(), IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	atomicBacking := backing.(kvstore.AtomicKVStore) //nolint:errcheck // proved above in the sibling test

	faulting := &guardFaultStore{AtomicKVStore: atomicBacking}
	index, err := newLiveIdentityIndex(faulting)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	if _, rerr := index.Record(ctx, IdentityUser, "1", "acme"); rerr != nil {
		t.Fatalf("Record: %v", rerr)
	}

	faulting.failGuard = true
	err = index.Forget(ctx, IdentityUser, "1", "acme")
	faulting.failGuard = false
	if !errors.Is(err, errGuardFault) {
		t.Fatalf("Forget with a failing guard read = %v, want the fault propagated", err)
	}

	if holderClaim, held, lerr := index.Lookup(ctx, IdentityUser, "1"); lerr != nil || !held || holderClaim.Tenant != "acme" {
		t.Fatalf("claim after a FAILED guard read = (%q, %v, %v); the release "+
			"acted on a comparison it could not make", holderClaim.Tenant, held, lerr)
	}
}

var errGuardFault = errors.New("injected guard read fault")

// guardFaultStore fails the guarded delete's own read.
type guardFaultStore struct {
	kvstore.AtomicKVStore
	failGuard bool
}

// HasGuardedBatch reports the wrapped store's answer: Record refuses a
// deletable tenant's claim on a store that does not report an atomic batch.
func (s *guardFaultStore) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(s.AtomicKVStore) }

// PutAllIfAllUnchanged forwards the guarded batch Record writes the claim and
// its per-tenant entry with (go-qrdb#1787).
func (s *guardFaultStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return forwardGuardedBatch(ctx, s.AtomicKVStore, guards, writes)
}

// PutAllIfUnchanged is PutAllIfAllUnchanged with one guard.
func (s *guardFaultStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return forwardGuardedBatch(ctx, s.AtomicKVStore, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (s *guardFaultStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if s.failGuard {
		return false, errGuardFault
	}
	return s.AtomicKVStore.CompareAndDelete(ctx, key, expected)
}

func (s *guardFaultStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return false, nil
}

// TestIdentityIndex_PrepareClaimMatchesRecordsOwnKey covers go-qrdb#555's
// PrepareClaim: it must derive the EXACT key Record itself writes, or a
// caller folding it into an external guarded batch would silently claim a
// DIFFERENT entry than Record would have. Writing PrepareClaim's own output
// by hand and reading it back through Lookup is the same round trip
// Record's normal path takes, so agreement here is agreement on the wire.
func TestIdentityIndex_PrepareClaimMatchesRecordsOwnKey(t *testing.T) {
	kv := newMemKVStore()
	index, err := newLiveIdentityIndex(kv)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	ctx := context.Background()

	prepared, token, err := index.PrepareClaim(IdentityRole, "role-1", "acme")
	if err != nil {
		t.Fatalf("PrepareClaim: %v", err)
	}
	// The claim, then its per-tenant entry holding the same token.
	if len(prepared) != 2 {
		t.Fatalf("PrepareClaim returned %d writes, want the claim and its tenant entry", len(prepared))
	}
	claimKV, entryKV := prepared[0], prepared[1]
	if entryKV.Key != identityTenantEntryKey("acme", IdentityRole, "role-1") || string(entryKV.Value) != token {
		t.Fatalf("PrepareClaim entry = %q=%q, want the acme entry holding the token", entryKV.Key, entryKV.Value)
	}
	if token == "" {
		t.Fatal("PrepareClaim returned an empty token")
	}
	if claimKV.Key == "" {
		t.Fatal("PrepareClaim returned an empty key")
	}
	if string(claimKV.Value) != token {
		t.Errorf("claimKV.Value = %q, want the same bytes as token %q", claimKV.Value, token)
	}

	// Write the prepared claim BY HAND, exactly as an external guarded batch
	// would, then confirm the ordinary Lookup path resolves it.
	if err := kv.Put(ctx, claimKV.Key, claimKV.Value); err != nil {
		t.Fatalf("Put(claimKV): %v", err)
	}
	claim, held, err := index.Lookup(ctx, IdentityRole, "role-1")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !held || claim.Tenant != "acme" || claim.Token != token {
		t.Fatalf("Lookup = (%+v, %v), want a held claim for acme with token %q", claim, held, token)
	}

	// Record itself must refuse now: PrepareClaim performed no write of its
	// own, so the key it named was free until the Put above, and Record over
	// the SAME id must see it exactly as if Record had claimed it directly.
	if _, err := index.Record(ctx, IdentityRole, "role-1", "acme"); err == nil {
		t.Fatal("expected Record to refuse a key PrepareClaim's output already occupies")
	}
}

// TestIdentityIndex_PrepareClaimTokensAreDistinct covers the nonce half of
// PrepareClaim: two calls for the same id must never mint the same token,
// or two concurrent callers folding a claim into two different external
// batches could not be told apart by Forget later.
func TestIdentityIndex_PrepareClaimTokensAreDistinct(t *testing.T) {
	index, err := newLiveIdentityIndex(newMemKVStore())
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	_, tokenA, err := index.PrepareClaim(IdentityRole, "role-1", "acme")
	if err != nil {
		t.Fatalf("PrepareClaim (a): %v", err)
	}
	_, tokenB, err := index.PrepareClaim(IdentityRole, "role-1", "acme")
	if err != nil {
		t.Fatalf("PrepareClaim (b): %v", err)
	}
	if tokenA == tokenB {
		t.Errorf("two PrepareClaim calls minted the same token %q", tokenA)
	}
}

// TestIdentityIndex_PrepareClaimCanonicalizesSystemTenant covers the same
// system-tenant canonicalization Record applies, so a claim PrepareClaim
// prepares for the system tenant resolves to the same tenant Record would
// have recorded regardless of which spelling the caller used.
func TestIdentityIndex_PrepareClaimCanonicalizesSystemTenant(t *testing.T) {
	index, err := newLiveIdentityIndex(newMemKVStore())
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	prepared, token, err := index.PrepareClaim(IdentityRole, "role-1", "system")
	if err != nil {
		t.Fatalf("PrepareClaim: %v", err)
	}
	if got := tenantFromClaimToken(token); got != tenantid.System {
		t.Errorf("tenant encoded in token = %q, want %q", got, tenantid.System)
	}
	// The system tenant is never torn down: its claim takes no tenant entry.
	if len(prepared) != 1 || prepared[0].Key != identityIndexKey(IdentityRole, "role-1") {
		t.Errorf("PrepareClaim(system) writes = %v, want the claim alone", prepared)
	}
}

// TestIdentityIndex_PrepareClaimRefusesEmptyID matches Record's own refusal
// for an empty id.
func TestIdentityIndex_PrepareClaimRefusesEmptyID(t *testing.T) {
	index, err := newLiveIdentityIndex(newMemKVStore())
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	_, _, err = index.PrepareClaim(IdentityRole, "", "acme")
	if !errors.Is(err, ErrEmptyIdentityID) {
		t.Fatalf("PrepareClaim(\"\") err = %v, want ErrEmptyIdentityID", err)
	}
}

// homeSetLocator places the tenants it names in their home stores and every
// other tenant in the shared store.
type homeSetLocator map[string]bool

func (l homeSetLocator) InHome(_ context.Context, tenantID string) (bool, error) {
	return l[tenantID], nil
}

// PrepareClaim on an index that locates home stores never prepares the
// global claim and per-tenant entry Record would not write: Record claims
// nothing for a tenant in its home store, and PrepareClaim cannot ask the
// locator, so it refuses every deletable tenant, isolated or not, and
// prepares the system tenant's claim alone (Codex round 2 on #2075).
func TestIdentityIndex_PrepareClaimRefusesADeletableTenantOnAHomeLocatingIndex(t *testing.T) {
	index, err := newLiveIdentityIndex(newMemKVStore())
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := index.(*kvIdentityIndex)
	kv.home = homeSetLocator{"iso": true}

	for _, tenantID := range []string{"iso", "acme"} {
		writes, token, err := kv.PrepareClaim(IdentityUser, "u-1", tenantID)
		if !errors.Is(err, errPrepareClaimPlacementUnknown) {
			t.Fatalf("PrepareClaim(%s) err = %v, want errPrepareClaimPlacementUnknown", tenantID, err)
		}
		if len(writes) != 0 || token != "" {
			t.Fatalf("PrepareClaim(%s) prepared %v (token %q), want nothing", tenantID, writes, token)
		}
	}

	writes, _, err := kv.PrepareClaim(IdentityUser, "u-1", tenantid.System)
	if err != nil {
		t.Fatalf("PrepareClaim(system): %v", err)
	}
	if len(writes) != 1 || writes[0].Key != identityIndexKey(IdentityUser, "u-1") {
		t.Fatalf("PrepareClaim(system) writes = %v, want the claim alone", writes)
	}
}

// newSystemIdentityIndex is an IdentityIndex over an in-memory atomic store
// in the system tenant's identity namespace.
func newSystemIdentityIndex(t *testing.T) IdentityIndex {
	t.Helper()
	backing, err := kvstore.NewNamespacedKVStore(
		kvstoretest.NewGuardedMemoryStore(), IdentityNamespace(tenantid.System))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	index, err := newLiveIdentityIndex(backing)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	return index
}

var errIndexFault = errors.New("identity index fault")

// faultIdentityIndex fails Lookup or Forget on demand and otherwise
// delegates to the wrapped index.
type faultIdentityIndex struct {
	IdentityIndex
	failLookup bool
	failForget bool
}

func (f *faultIdentityIndex) Lookup(ctx context.Context, kind IdentityKind, id string) (Claim, bool, error) {
	if f.failLookup {
		return Claim{}, false, errIndexFault
	}
	return f.IdentityIndex.Lookup(ctx, kind, id)
}

func (f *faultIdentityIndex) Forget(ctx context.Context, kind IdentityKind, id, token string) error {
	if f.failForget {
		return errIndexFault
	}
	return f.IdentityIndex.Forget(ctx, kind, id, token)
}

var _ IdentityIndex = (*faultIdentityIndex)(nil)

func TestIdentityID_FormatsDecimal(t *testing.T) {
	tests := []struct {
		in   uint64
		want string
	}{
		{0, "0"},
		{42, "42"},
		{18446744073709551615, "18446744073709551615"},
	}
	for _, tt := range tests {
		if got := IdentityID(tt.in); got != tt.want {
			t.Errorf("IdentityID(%d) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestIdentityIndexErrors_Messages(t *testing.T) {
	cause := errors.New("store down")
	tests := []struct {
		name string
		err  error
		want []string
	}{
		{"conflict", &IdentityClaimConflictError{Kind: IdentityUser, ID: "7"}, []string{string(IdentityUser), "7", "already claimed"}},
		{"stale", &IdentityClaimStaleError{Kind: IdentityRole, ID: "admin"}, []string{string(IdentityRole), "admin", "no longer"}},
		{"index", &IdentityIndexError{Op: "lookup", Kind: IdentityUser, ID: "7", Err: cause}, []string{"lookup", "7", "store down"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := tt.err.Error()
			for _, w := range tt.want {
				if !strings.Contains(msg, w) {
					t.Errorf("Error() = %q, want it to contain %q", msg, w)
				}
			}
		})
	}
	if !errors.Is(&IdentityIndexError{Op: "lookup", Err: cause}, cause) {
		t.Fatal("IdentityIndexError does not unwrap to its cause")
	}
}

func TestReconcileDeletedIdentity(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name         string
		owner        string
		recordFor    string // tenant holding the claim; "" records nothing
		id           string
		nilIndex     bool
		fault        faultIdentityIndex
		wantReleased bool
		wantErr      error
		wantHeld     bool
	}{
		{name: "nil index", nilIndex: true, id: "1"},
		{name: "empty id", id: ""},
		{name: "not held", id: "1"},
		{name: "held by owner", recordFor: "acme", owner: "acme", id: "1", wantReleased: true},
		{name: "system owner canonicalizes", recordFor: tenantid.System, owner: "", id: "1", wantReleased: true},
		{name: "held by another tenant", recordFor: "other", owner: "acme", id: "1", wantHeld: true},
		{name: "lookup fails", recordFor: "acme", owner: "acme", id: "1",
			fault: faultIdentityIndex{failLookup: true}, wantErr: errIndexFault},
		{name: "forget fails", recordFor: "acme", owner: "acme", id: "1",
			fault: faultIdentityIndex{failForget: true}, wantErr: errIndexFault},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := newSystemIdentityIndex(t)
			if tt.recordFor != "" {
				if _, err := base.Record(ctx, IdentityUser, tt.id, tt.recordFor); err != nil {
					t.Fatalf("Record: %v", err)
				}
			}
			fault := tt.fault
			fault.IdentityIndex = base
			var index IdentityIndex = &fault
			if tt.nilIndex {
				index = nil
			}
			released, err := ReconcileDeletedIdentity(ctx, index, IdentityUser, tt.id, tt.owner)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ReconcileDeletedIdentity: %v", err)
			}
			if released != tt.wantReleased {
				t.Fatalf("released = %v, want %v", released, tt.wantReleased)
			}
			if tt.id == "" || tt.nilIndex {
				return
			}
			if _, held, lerr := base.Lookup(ctx, IdentityUser, tt.id); lerr != nil || held != tt.wantHeld {
				t.Fatalf("after reconcile held = %v (err %v), want %v", held, lerr, tt.wantHeld)
			}
		})
	}
}

func TestReconcileDeletedIdentity_StaleReleaseReportsNothingReleased(t *testing.T) {
	ctx := context.Background()
	base := newSystemIdentityIndex(t)
	if _, err := base.Record(ctx, IdentityRole, "r", "acme"); err != nil {
		t.Fatalf("Record: %v", err)
	}
	stale := &staleForgetIndex{IdentityIndex: base}
	released, err := ReconcileDeletedIdentity(ctx, stale, IdentityRole, "r", "acme")
	if err != nil || released {
		t.Fatalf("ReconcileDeletedIdentity on a stale release = (%v, %v), want (false, nil)", released, err)
	}
}

// staleForgetIndex answers every Forget as if a newer claim had replaced
// the one read.
type staleForgetIndex struct{ IdentityIndex }

func (s *staleForgetIndex) Forget(_ context.Context, kind IdentityKind, id, _ string) error {
	return &IdentityClaimStaleError{Kind: kind, ID: id}
}

var _ IdentityIndex = (*staleForgetIndex)(nil)

func TestOwningTenant(t *testing.T) {
	tests := []struct {
		name      string
		caller    string
		recordFor string
		id        string
		nilIndex  bool
		failLook  bool
		want      string
		wantErr   error
	}{
		{name: "nil index routes to caller", caller: "acme", nilIndex: true, id: "1", want: "acme"},
		{name: "empty id routes to caller", caller: "acme", id: "", want: "acme"},
		{name: "unclaimed routes to caller", caller: "acme", id: "1", want: "acme"},
		{name: "own claim", caller: "acme", recordFor: "acme", id: "1", want: "acme"},
		{name: "foreign claim routes to caller", caller: "acme", recordFor: "other", id: "1", want: "acme"},
		{name: "lookup fails", caller: "acme", id: "1", failLook: true, wantErr: errIndexFault},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := WithTenantID(context.Background(), tt.caller)
			base := newSystemIdentityIndex(t)
			if tt.recordFor != "" {
				if _, err := base.Record(ctx, IdentityUser, tt.id, tt.recordFor); err != nil {
					t.Fatalf("Record: %v", err)
				}
			}
			var index IdentityIndex = &faultIdentityIndex{IdentityIndex: base, failLookup: tt.failLook}
			if tt.nilIndex {
				index = nil
			}
			got, err := OwningTenant(ctx, index, IdentityUser, tt.id, "get user")
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("OwningTenant = (%q, %v), want (%q, nil)", got, err, tt.want)
			}
		})
	}
}

// A claim whose first proposal errored, whose re-proposal applied, and whose
// Record was canceled before it returned is taken back; the first proposal,
// landing only after the take-back, is refused by the token's release marker
// instead of resurrecting a claim and an entry no caller holds (Codex round 3
// on #2075).
func TestRecord_RetriedClaimTakenBackRefusesTheFirstProposal(t *testing.T) {
	store := &lateLandingStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true}
	idx, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	kv.live = &tombstoneAfterClaim{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The caller goes away while the read-back runs; the re-proposal applies.
	kv.afterReadBack = cancel

	if _, err := kv.Record(ctx, IdentityUser, "u-1", "acme"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Record err = %v, want context.Canceled", err)
	}
	if store.pending == nil {
		t.Fatal("the first proposal was never held back")
	}
	bg := context.Background()
	assertNoClaimOrEntry(t, bg, kv, IdentityUser, "u-1", "acme")
	store.pending()
	assertNoClaimOrEntry(t, bg, kv, IdentityUser, "u-1", "acme")
}

// fenceMovingLocator places every tenant outside its home store, and moves
// the tenant's teardown fence as it answers: a teardown and an id reuse run
// between Record's fence read and its placement read.
type fenceMovingLocator struct {
	store kvstore.KVStore
	calls int
}

func (l *fenceMovingLocator) InHome(ctx context.Context, tenantID string) (bool, error) {
	l.calls++
	return false, writeFence(ctx, l.store, tenantID)
}

// Record reads the teardown fence BEFORE it resolves the tenant's placement:
// a teardown that ran in between refuses the batch, so a request that
// resolved an earlier generation's placement cannot write into the system
// store under a fence read from the later one (Codex round 3 on #2075).
func TestRecord_FenceReadBeforePlacementRefusesAReuseInBetween(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	idx, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	kv.live = &tombstoneAfterClaim{}
	locator := &fenceMovingLocator{store: store}
	kv.home = locator

	_, err = kv.Record(ctx, IdentityUser, "u-1", "acme")
	if locator.calls == 0 {
		t.Fatal("the placement was never resolved")
	}
	if !errors.Is(err, ErrIdentityTenantRetiring) {
		t.Fatalf("Record err = %v, want ErrIdentityTenantRetiring", err)
	}
	assertNoClaimOrEntry(t, ctx, kv, IdentityUser, "u-1", "acme")
}


// fenceReadFaultStore fails every read of a teardown fence, as a system
// identity store that cannot serve does.
type fenceReadFaultStore struct {
	*kvstoretest.GuardedMemoryStore
}

func (s fenceReadFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, identityFenceKeyPrefix) {
		return nil, errAmbiguousCommit
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

// homeLocatorFunc answers InHome with a function.
type homeLocatorFunc func(context.Context, string) (bool, error)

func (f homeLocatorFunc) InHome(ctx context.Context, tenantID string) (bool, error) {
	return f(ctx, tenantID)
}

// A tenant placed in its home store takes no claim, so its create never
// reads the system-side teardown fence: a system identity store that cannot
// serve that read does not refuse it (Codex round 5 on #2075). A shared
// tenant's create still needs the fence and fails.
func TestRecord_HomeTenantDoesNotReadTheSystemFence(t *testing.T) {
	ctx := context.Background()
	store := fenceReadFaultStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	idx, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	kv.live = &tombstoneAfterClaim{}
	kv.home = homeLocatorFunc(func(_ context.Context, tenantID string) (bool, error) {
		return tenantID == "iso", nil
	})

	if tok, err := kv.Record(ctx, IdentityUser, "u-1", "iso"); err != nil || tok != "" {
		t.Fatalf("Record for a home tenant = (%q, %v), want no claim and no error", tok, err)
	}
	if _, err := kv.Record(ctx, IdentityUser, "u-2", "acme"); !errors.Is(err, errAmbiguousCommit) {
		t.Fatalf("Record for a shared tenant = %v, want the fence read's error", err)
	}
}

// noBatchStore has the guarded batch's methods but reports, as the daemon's
// adapter without a transaction service does, that it cannot run one.
type noBatchStore struct {
	*kvstoretest.GuardedMemoryStore
}

func (noBatchStore) HasGuardedBatch() bool { return false }

// ClaimFence refuses a store that reports no guarded batch, as Record does:
// the caller would fold the claim into a batch the store would split (Codex
// round 3 on #2075).
func TestClaimFence_RefusesAStoreWithoutAGuardedBatch(t *testing.T) {
	idx, err := newLiveIdentityIndex(noBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()})
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	if _, err := ClaimFenceGuards(context.Background(), idx, "acme"); !errors.Is(err, ErrIdentityStoreNotAtomic) {
		t.Fatalf("ClaimFenceGuards err = %v, want ErrIdentityStoreNotAtomic", err)
	}
}

// stallingTakeBackStore never answers a take-back batch until its context
// ends, as a store that lost its quorum does.
type stallingTakeBackStore struct {
	*kvstoretest.GuardedMemoryStore
}

func (s stallingTakeBackStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if len(writes) > 0 && writes[0].Delete {
		<-ctx.Done()
		return false, ctx.Err()
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// The take-back of a claim refused by the tenant's tombstone runs on a
// bounded context: a store that never answers returns the refusal with the
// bound's error instead of holding the request forever (Codex round 3 on
// #2075).
func TestRecord_TombstoneTakeBackIsBounded(t *testing.T) {
	store := stallingTakeBackStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	idx, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	live := &tombstoneAfterClaim{}
	kv.live = live
	kv.afterClaim = func() { live.deleted = true }

	done := make(chan error, 1)
	go func() {
		_, err := kv.Record(context.Background(), IdentityUser, "u-1", "acme")
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Record err = %v, want the take-back's bound exceeded", err)
		}
		assertTenantDeleted(t, err)
	case <-time.After(4 * recordReadBackTimeout):
		t.Fatal("the take-back of a refused claim never returned")
	}
}
