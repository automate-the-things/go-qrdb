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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/invite"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// serialStore is a GuardedMemoryStore whose guarded batches are atomic against
// the ordinary writes too, as a replicated store's are: every write is one
// step of one log.
type serialStore struct {
	*kvstoretest.GuardedMemoryStore
	mu sync.RWMutex
}

func newSerialStore() *serialStore {
	return &serialStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
}

func (s *serialStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.GuardedMemoryStore.Get(ctx, key)
}

func (s *serialStore) Exists(ctx context.Context, key string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.GuardedMemoryStore.Exists(ctx, key)
}

func (s *serialStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.GuardedMemoryStore.List(ctx, prefix)
}

func (s *serialStore) Put(ctx context.Context, key string, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.GuardedMemoryStore.Put(ctx, key, value)
}

func (s *serialStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

func (s *serialStore) PutIfAllAbsent(ctx context.Context, key string, value []byte, fences ...string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.GuardedMemoryStore.PutIfAllAbsent(ctx, key, value, fences...)
}

func (s *serialStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.GuardedMemoryStore.CompareAndSwap(ctx, key, expected, next)
}

func (s *serialStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.GuardedMemoryStore.CompareAndDelete(ctx, key, expected)
}

func (s *serialStore) Delete(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.GuardedMemoryStore.Delete(ctx, key)
}

func (s *serialStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (s *serialStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// The stores a redemption reaches, as the tap names them.
const (
	tapFactors = "factors"
	tapInvites = "invites"
	tapUsers   = "users"
)

// The verbs a tap records.
const (
	verbGet   = "get"
	verbList  = "list"
	verbWrite = "write"
	verbBatch = "batch"
)

// tappedOp is one call a redemption made on one of its stores. keys are the
// key read or listed, or the keys written; a batch that writes nothing has
// none and names what it asked about in guards.
type tappedOp struct {
	store, verb  string
	keys, guards []string
}

// writes reports whether the call can change the store.
func (o tappedOp) writes() bool {
	return o.verb == verbWrite || o.verb == verbBatch && len(o.keys) > 0
}

// storeTap records, in one order, every call on the stores of a redemption and
// lets a test fault the calls of the factor store.
type storeTap struct {
	mu  sync.Mutex
	ops []tappedOp

	// Each hook decides a factor-store call; next is the real one.
	get   func(ctx context.Context, key string, next func() ([]byte, error)) ([]byte, error)
	list  func(ctx context.Context, prefix string, next func() ([]string, error)) ([]string, error)
	batch func(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV, next func(context.Context) (bool, error)) (bool, error)
}

func (p *storeTap) record(op tappedOp) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ops = append(p.ops, op)
}

// log returns the calls recorded so far.
func (p *storeTap) log() []tappedOp {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.ops)
}

// reset forgets the calls recorded so far.
func (p *storeTap) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ops = nil
}

// heal removes every fault.
func (p *storeTap) heal() { p.get, p.list, p.batch = nil, nil, nil }

// factorOps returns the calls of ops made on the factor store.
func factorOps(ops []tappedOp) []tappedOp {
	return slices.DeleteFunc(slices.Clone(ops), func(o tappedOp) bool { return o.store != tapFactors })
}

// tappedStore is one of a redemption's stores: base seen through a tap.
type tappedStore struct {
	*serialStore
	name string
	tap  *storeTap
}

func (s *tappedStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.tap.record(tappedOp{store: s.name, verb: verbGet, keys: []string{key}})
	next := func() ([]byte, error) { return s.serialStore.Get(ctx, key) }
	if s.name == tapFactors && s.tap.get != nil {
		return s.tap.get(ctx, key, next)
	}
	return next()
}

func (s *tappedStore) Exists(ctx context.Context, key string) (bool, error) {
	s.tap.record(tappedOp{store: s.name, verb: verbGet, keys: []string{key}})
	return s.serialStore.Exists(ctx, key)
}

func (s *tappedStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.tap.record(tappedOp{store: s.name, verb: verbList, keys: []string{prefix}})
	next := func() ([]string, error) { return s.serialStore.List(ctx, prefix) }
	if s.name == tapFactors && s.tap.list != nil {
		return s.tap.list(ctx, prefix, next)
	}
	return next()
}

func (s *tappedStore) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	s.tap.record(tappedOp{store: s.name, verb: verbList, keys: []string{prefix}})
	return s.serialStore.Scan(ctx, prefix, fn)
}

func (s *tappedStore) wrote(keys ...string) {
	s.tap.record(tappedOp{store: s.name, verb: verbWrite, keys: keys})
}

func (s *tappedStore) Put(ctx context.Context, key string, value []byte) error {
	s.wrote(key)
	return s.serialStore.Put(ctx, key, value)
}

func (s *tappedStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	s.wrote(key)
	return s.serialStore.PutIfAbsent(ctx, key, value)
}

func (s *tappedStore) PutIfAllAbsent(ctx context.Context, key string, value []byte, fences ...string) (bool, error) {
	s.wrote(key)
	return s.serialStore.PutIfAllAbsent(ctx, key, value, fences...)
}

func (s *tappedStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	s.wrote(key)
	return s.serialStore.CompareAndSwap(ctx, key, expected, next)
}

func (s *tappedStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	s.wrote(key)
	return s.serialStore.CompareAndDelete(ctx, key, expected)
}

func (s *tappedStore) Delete(ctx context.Context, key string) error {
	s.wrote(key)
	return s.serialStore.Delete(ctx, key)
}

func (s *tappedStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (s *tappedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	op := tappedOp{store: s.name, verb: verbBatch}
	for _, g := range guards {
		op.guards = append(op.guards, g.Key)
	}
	for _, w := range writes {
		op.keys = append(op.keys, w.Key)
	}
	s.tap.record(op)
	next := func(ctx context.Context) (bool, error) {
		return s.serialStore.PutAllIfAllUnchanged(ctx, guards, writes)
	}
	if s.name == tapFactors && s.tap.batch != nil {
		return s.tap.batch(ctx, guards, writes, next)
	}
	return next(ctx)
}

// wrappingResolver resolves a tenant to wrap of the fixture's store of it. It
// returns the same store for the same tenant every time, as the routed
// services expect.
type wrappingResolver struct {
	*invitationResolver
	wrap func(*serialStore) kvstore.KVStore

	mu      sync.Mutex
	wrapped map[string]kvstore.KVStore
}

func (r *wrappingResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	base, err := r.invitationResolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.wrapped[tenantID]; ok {
		return s, nil
	}
	s := r.wrap(base.(*serialStore))
	r.wrapped[tenantID] = s
	return s, nil
}

// errStoreIO stands in for a storage fault.
var errStoreIO = errors.New("test: input/output error")

// provedAttestation is what the tests' enroller proves about a passkey's key.
var provedAttestation = auth.VerifiedAttestation{
	Level:  auth.AttestationLevelHardware,
	AAGUID: "08987058cadc4b81b6e130de50dcbe96",
}

// redemptionFixture is an invitationFixture whose tenant acme is redeemed
// through tapped stores. The embedded fixture reaches the same stores
// directly, as another node would: what it does is not in the tap's log.
type redemptionFixture struct {
	*invitationFixture
	tap      *storeTap
	base     *serialStore           // acme's store, untapped
	factors  *userAuthFactorService // acme's, over the tapped store
	direct   *userAuthFactorService // acme's, over base
	trail    *audit.RingBuffer      // what the redeemer and its user store recorded
	redeemer *InvitationService
}

func newRedemptionFixture(t *testing.T) *redemptionFixture {
	t.Helper()
	f := &redemptionFixture{
		invitationFixture: newInvitationFixtureOver(t, func() kvstore.KVStore { return newSerialStore() }),
		tap:               &storeTap{},
		trail:             audit.NewRingBuffer(1 << 12),
	}
	base, err := f.kv.Resolve(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Resolve(acme): %v", err)
	}
	f.base = base.(*serialStore)
	f.direct, err = newUserAuthFactorService(UserAuthFactorServiceConfig{KV: f.base, UserStateUpdater: newStubUserStateUpdater()})
	if err != nil {
		t.Fatalf("direct factor service: %v", err)
	}
	routed := f.routedFactors(t, f.tapped(tapFactors))
	f.factors, err = routed.serviceForTenant(context.Background(), "acme")
	if err != nil {
		t.Fatalf("tapped factor service: %v", err)
	}
	f.factors.reconcilePollInterval = time.Millisecond
	f.redeemer = f.redeemerOver(t, routed)
	f.tap.reset()
	return f
}

// tapped is a resolver of the fixture's stores seen through the tap as name.
func (f *redemptionFixture) tapped(name string) *wrappingResolver {
	return f.wrapping(func(s *serialStore) kvstore.KVStore { return &tappedStore{serialStore: s, name: name, tap: f.tap} })
}

func (f *redemptionFixture) wrapping(wrap func(*serialStore) kvstore.KVStore) *wrappingResolver {
	return &wrappingResolver{invitationResolver: f.kv, wrap: wrap, wrapped: map[string]kvstore.KVStore{}}
}

// routedFactors is the tenant-routed factor service over resolver.
func (f *redemptionFixture) routedFactors(t *testing.T, resolver tenant.StoreResolver) *routingUserAuthFactorService {
	t.Helper()
	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{Resolver: resolver})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}
	return svc.(*routingUserAuthFactorService)
}

// deps are the collaborators of a redeemer over the tapped stores.
func (f *redemptionFixture) deps(t *testing.T, factors InvitationFactors) InvitationDeps {
	t.Helper()
	users, err := user.NewRoutingService(f.tapped(tapUsers), dao.NewAtomicIncrementGenerator(1<<20), user.WithAuditLogger(f.trail))
	if err != nil {
		t.Fatalf("tapped users: %v", err)
	}
	invites, err := invite.NewTenantStore(f.tapped(tapInvites))
	if err != nil {
		t.Fatalf("tapped invites: %v", err)
	}
	return InvitationDeps{
		Invitations: invites,
		Users:       users.(InvitationUsers),
		Activation:  users.(user.PendingActivationPreparer),
		Factors:     factors,
		TTL:         time.Hour,
		AuditLogger: f.trail,
		Tenants:     fixtureTenants,
	}
}

// redeemerOver is a redeemer over the tapped stores that records in factors.
func (f *redemptionFixture) redeemerOver(t *testing.T, factors InvitationFactors) *InvitationService {
	t.Helper()
	return NewInvitationService(f.deps(t, factors))
}

// invitedPasskey is a verified passkey record as an enroller returns it. Its
// two lookup credentials are its own.
func invitedPasskey(id string) *auth.AuthFactor {
	return &auth.AuthFactor{
		ID:             id,
		Type:           auth.AuthFactorFIDO2,
		Credential:     []byte("credential of " + id),
		SPKICredential: []byte("spki of " + id),
		Label:          id,
		Metadata: map[string]string{
			auth.MetadataPasskeyPublicKey: "pQECAyYgASFYIA",
			auth.MetadataPasskeyFlags:     "69",
			auth.MetadataPasskeySignCount: "7",
		},
	}
}

// enrolling is an Enrol that proves factor.
func enrolling(factor *auth.AuthFactor) func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
	return func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
		return factor, provedAttestation, nil
	}
}

// redeem redeems token in acme with the passkey id.
func (f *redemptionFixture) redeem(token, id string) (*RedeemedInvitationFactor, error) {
	return redeemWith(context.Background(), f.redeemer, token, enrolling(invitedPasskey(id)))
}

func redeemWith(ctx context.Context, svc *InvitationService, token string, enrol func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error)) (*RedeemedInvitationFactor, error) {
	return svc.RedeemInvitationWithFactor(ctx, &RedeemInvitationFactorRequest{TenantID: "acme", Token: token, Enrol: enrol})
}

// accountKey is the key of the account's primary record.
func (f *redemptionFixture) accountKey(t *testing.T, userID uint64) string {
	t.Helper()
	activation, err := f.users.(user.PendingActivationPreparer).PrepareActivation(tenant.WithTenantID(context.Background(), "acme"), userID)
	if err != nil {
		t.Fatalf("PrepareActivation(%d): %v", userID, err)
	}
	return activation.Write.Key
}

// onCommit has the tap hand every batch that writes key to act and pass every
// other one through.
func (f *redemptionFixture) onCommit(key string, act func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error)) {
	f.tap.batch = func(ctx context.Context, _ []kvstore.Guard, writes []kvstore.KV, next func(context.Context) (bool, error)) (bool, error) {
		if slices.ContainsFunc(writes, func(w kvstore.KV) bool { return w.Key == key }) {
			return act(ctx, next)
		}
		return next(ctx)
	}
}

// dumpStore is every record of store.
func dumpStore(t *testing.T, store kvstore.KVStore) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	keys, err := store.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, key := range keys {
		if out[key], err = store.Get(context.Background(), key); err != nil {
			t.Fatalf("Get(%s): %v", key, err)
		}
	}
	return out
}

// requireUnchanged fails unless store still holds exactly before.
func requireUnchanged(t *testing.T, store kvstore.KVStore, before map[string][]byte) {
	t.Helper()
	after := dumpStore(t, store)
	for key := range after {
		if !bytes.Equal(before[key], after[key]) {
			t.Errorf("%s = %q, was %q", key, after[key], before[key])
		}
	}
	for key := range before {
		if _, ok := after[key]; !ok {
			t.Errorf("%s is gone", key)
		}
	}
}

// requireNoFactorKeys fails if store holds any factor record, index entry or
// factor set.
func requireNoFactorKeys(t *testing.T, store kvstore.KVStore) {
	t.Helper()
	for key := range dumpStore(t, store) {
		for _, prefix := range []string{userFactorPrimaryPrefix, userFactorByUserPrefix, userFactorLookupPrefix, userFactorSetPrefix} {
			if strings.HasPrefix(key, prefix) {
				t.Errorf("factor key %s exists", key)
			}
		}
	}
}

// requireNoTraceOf fails if factor has a primary record or an index entry.
func (f *redemptionFixture) requireNoTraceOf(t *testing.T, factor *auth.AuthFactor) {
	t.Helper()
	for _, key := range append(factorIndexKeys(factor), primaryKey(factor.ID)) {
		if raw, err := f.base.Get(context.Background(), key); err != nil || raw != nil {
			t.Errorf("%s = %q, %v; want it absent", key, raw, err)
		}
	}
}

// requireRedeemable fails unless token is unspent, its account is pending and
// no factor key exists.
func (f *redemptionFixture) requireRedeemable(t *testing.T, inv *Invitation) {
	t.Helper()
	if _, err := f.invites.Lookup(context.Background(), "acme", inv.Token); err != nil {
		t.Errorf("the token is spent: %v", err)
	}
	f.requirePending(t, inv.UserID)
	requireNoFactorKeys(t, f.base)
}

func (f *redemptionFixture) requirePending(t *testing.T, userID uint64) {
	t.Helper()
	if u := f.account(t, "acme", userID); u.Lifecycle != user.LifecyclePending {
		t.Errorf("account is %s, want pending", u.Lifecycle)
	}
}

// requireActivatedWith fails unless the account is active and holds exactly
// the passkey id, with every index entry, the passkey values and the
// attestation the enroller proved.
func (f *redemptionFixture) requireActivatedWith(t *testing.T, userID uint64, id string) {
	t.Helper()
	ctx := context.Background()
	if u := f.account(t, "acme", userID); u.Lifecycle != user.LifecycleActive {
		t.Errorf("account is %s, want active", u.Lifecycle)
	}
	held, err := f.direct.ListStrict(ctx, userID)
	if err != nil || len(held) != 1 {
		t.Fatalf("the account holds %d factors (%v), want 1", len(held), err)
	}
	got, want := held[0], invitedPasskey(id)
	want.UserID = userID
	if got.ID != id || got.Type != auth.AuthFactorFIDO2 || got.UserID != userID || got.RevokedAt != nil ||
		got.CreatedBy != auth.FactorCreatedBySelf || !bytes.Equal(got.Credential, want.Credential) {
		t.Errorf("factor = %+v", got)
	}
	if md := provedAttestation.Stamp(want.Metadata); !maps.Equal(got.Metadata, md) {
		t.Errorf("metadata = %v, want %v", got.Metadata, md)
	}
	for _, key := range factorIndexKeys(want) {
		if raw, err := f.base.Get(ctx, key); err != nil || string(raw) != id {
			t.Errorf("%s = %q, %v; want %s", key, raw, err, id)
		}
	}
	raw, err := f.base.Get(ctx, factorSetKey(userID))
	if err != nil {
		t.Fatal(err)
	}
	var set factorSet
	if err := json.Unmarshal(raw, &set); err != nil {
		t.Fatalf("factor set %q: %v", raw, err)
	}
	if len(set.Active) != 1 || set.Active[id] != auth.AuthFactorFIDO2 || set.Version == 0 {
		t.Errorf("factor set = %+v", set)
	}
}

// requireTrail fails unless the redemptions recorded exactly want, each as
// action:outcome.
func (f *redemptionFixture) requireTrail(t *testing.T, want ...string) {
	t.Helper()
	var got []string
	for _, ev := range f.trail.Snapshot() {
		got = append(got, ev.Action+":"+ev.Outcome)
	}
	if !slices.Equal(got, want) {
		t.Errorf("trail = %q, want %q", got, want)
	}
}

// The records of one redemption, by how far it got.
var (
	trailGated     = []string{"factor.enroll:permitted"}
	trailFailed    = []string{"factor.enroll:permitted", "factor.enroll:failure:cert-enrollment-failed"}
	trailActivated = []string{"factor.enroll:permitted", "update:success", "activate_pending:success", "factor.enroll:success"}
)

// requireReinvitable re-invites the still pending account, redeems the new
// token with the passkey id and returns the new invitation.
func (f *redemptionFixture) requireReinvitable(t *testing.T, inv *Invitation, id string) *Invitation {
	t.Helper()
	again, err := f.svc.InviteUser(f.admin("acme"), &InviteUserRequest{TenantID: "acme", Username: inv.Username})
	if err != nil {
		t.Fatalf("re-invite: %v", err)
	}
	if _, err := f.redeem(again.Token, id); err != nil {
		t.Fatalf("redeeming the new token: %v", err)
	}
	f.requireActivatedWith(t, inv.UserID, id)
	return again
}
