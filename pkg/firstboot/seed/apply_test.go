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

package seed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
)

// memLedger is an in-memory Ledger.
type memLedger struct {
	mu      sync.Mutex
	kv      map[string][]byte
	failPut func([]byte) bool
	writes  int
}

func newLedger() *memLedger { return &memLedger{kv: map[string][]byte{}} }

func (l *memLedger) PutIfAbsent(_ context.Context, k string, v []byte) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.kv[k]; ok {
		return false, nil
	}
	l.writes++
	l.kv[k] = append([]byte(nil), v...)
	return true, nil
}

func (l *memLedger) Get(_ context.Context, k string) ([]byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	v, ok := l.kv[k]
	if !ok {
		return nil, errors.New("not found")
	}
	return v, nil
}

func (l *memLedger) CompareAndSwap(_ context.Context, k string, expected, next []byte) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.kv[k]
	if !ok || !bytes.Equal(cur, expected) {
		return false, nil
	}
	if bytes.Equal(expected, next) {
		return true, nil
	}
	if l.failPut != nil && l.failPut(next) {
		return false, errors.New("injected put failure")
	}
	l.writes++
	l.kv[k] = append([]byte(nil), next...)
	return true, nil
}

func (l *memLedger) CompareAndDelete(_ context.Context, k string, expected []byte) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.kv[k]
	if !ok || !bytes.Equal(cur, expected) {
		return false, nil
	}
	l.writes++
	delete(l.kv, k)
	return true, nil
}

// set overwrites k, as another claimant's write would.
func (l *memLedger) set(k string, v []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.kv[k] = append([]byte(nil), v...)
}

func (l *memLedger) record(t *testing.T) *ledgerRecord {
	t.Helper()
	raw, ok := l.kv[LedgerKey]
	if !ok {
		return nil
	}
	var rec ledgerRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	return &rec
}

// memTarget is an in-memory Target; failOn names an item whose Ensure
// fails, failRemove one whose Remove fails.
type memTarget struct {
	items      map[Item]bool
	calls      int
	failOn     Item
	failRemove Item
	// failExisted makes failOn's Ensure fail with an ExistedError.
	failExisted bool
	// onEnsure runs before each Ensure.
	onEnsure func(Item)
	removed  []Item
}

// existedError is an Ensure error about an item that existed before the call.
type existedError struct{}

func (existedError) Error() string     { return "exists and differs from the seed" }
func (existedError) ItemExisted() bool { return true }

// probingTarget is a memTarget that implements Prober.
type probingTarget struct{ *memTarget }

func (p probingTarget) Exists(_ context.Context, it Item) (bool, error) {
	return p.items[it], nil
}

func newTarget() *memTarget { return &memTarget{items: map[Item]bool{}} }

func (m *memTarget) ensure(it Item) (bool, error) {
	m.calls++
	if m.onEnsure != nil {
		m.onEnsure(it)
	}
	if it == m.failOn {
		if m.failExisted {
			return false, fmt.Errorf("ensure %s: %w", it, existedError{})
		}
		return false, errors.New("injected failure")
	}
	if m.items[it] {
		return false, nil
	}
	m.items[it] = true
	return true, nil
}

func (m *memTarget) EnsureTenant(_ context.Context, t Tenant) (bool, []byte, error) {
	created, err := m.ensure(Item{Kind: KindTenant, Tenant: t.ID})
	if created && t.FirstAdmin.CSRPEM != "" {
		return true, []byte("issued-for-" + t.ID), err
	}
	return created, nil, err
}

func (m *memTarget) EnsureRole(_ context.Context, tid string, r Role) (bool, error) {
	return m.ensure(Item{Kind: KindRole, Tenant: tid, Name: r.Name})
}

func (m *memTarget) EnsureAssignment(_ context.Context, tid string, a Assignment) (bool, error) {
	return m.ensure(Item{Kind: KindAssignment, Tenant: tid, Name: a.Username, Role: a.Role})
}

func (m *memTarget) EnsureDatabase(_ context.Context, tid string, d Database) (bool, error) {
	return m.ensure(Item{Kind: KindDatabase, Tenant: tid, Name: d.Name})
}

func (m *memTarget) Remove(_ context.Context, it Item) error {
	m.calls++
	if it == m.failRemove {
		return errors.New("injected remove failure")
	}
	m.removed = append(m.removed, it)
	delete(m.items, it)
	return nil
}

func openTestSeed(t *testing.T, s *signer, doc Document) *Seed {
	t.Helper()
	sd, err := Open(context.Background(), s.sealDoc(t, doc), s.v, testPolicy)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return sd
}

const allItems = 6 // 2 tenants, 1 role, 1 assignment, 2 databases

func TestApplyWritesTheSeedOnceAndARestartChangesNothing(t *testing.T) {
	ctx := context.Background()
	s := newSigner(t)
	sd := openTestSeed(t, s, testDoc(t))
	ledger, target := newLedger(), newTarget()

	res, err := Apply(ctx, sd, ledger, target, "node-1")
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if res.Unchanged || len(target.items) != allItems || string(res.IssuedCertPEM["globex"]) != "issued-for-globex" {
		t.Fatalf("result %+v, items %v", res, target.items)
	}
	if rec := ledger.record(t); rec == nil || rec.State != stateApplied || rec.Digest != sd.Digest {
		t.Fatalf("ledger record %+v", rec)
	}

	// A restart presents the same seed, re-opened from the same bytes, on
	// any node: nothing is written.
	calls, writes := target.calls, ledger.writes
	for _, holder := range []string{"node-1", "node-2"} {
		again := openTestSeed(t, s, sd.Document)
		res, err = Apply(ctx, again, ledger, target, holder)
		if err != nil || !res.Unchanged {
			t.Fatalf("%s: restart Apply = %+v, %v; want Unchanged", holder, res, err)
		}
	}
	if target.calls != calls || ledger.writes != writes {
		t.Fatalf("restart wrote: target calls %d->%d, ledger writes %d->%d", calls, target.calls, writes, ledger.writes)
	}
}

func TestApplyRefusesADifferentSeedWithNoWrite(t *testing.T) {
	ctx := context.Background()
	s := newSigner(t)
	ledger, target := newLedger(), newTarget()
	if _, err := Apply(ctx, openTestSeed(t, s, testDoc(t)), ledger, target, "node-1"); err != nil {
		t.Fatal(err)
	}
	doc := testDoc(t)
	doc.Tenants[0].Databases = append(doc.Tenants[0].Databases, Database{Name: "extra"})
	other := openTestSeed(t, s, doc)

	calls, writes, before := target.calls, ledger.writes, string(ledger.kv[LedgerKey])
	_, err := Apply(ctx, other, ledger, target, "node-1")
	var want *SeedMismatchError
	if !errors.As(err, &want) || want.Presented != other.Digest {
		t.Fatalf("err = %v, want *SeedMismatchError", err)
	}
	if target.calls != calls || ledger.writes != writes || string(ledger.kv[LedgerKey]) != before {
		t.Fatal("a refused seed wrote")
	}
}

// initialisedTarget is a memTarget on a cluster that was initialised
// without a seed and already serves the given tenants.
type initialisedTarget struct {
	*memTarget
	tenants []string
	err     error
}

func (t *initialisedTarget) InitialisedTenants(context.Context) ([]string, error) {
	return t.tenants, t.err
}

func TestApplyRefusesASeedOnAClusterInitialisedWithoutOne(t *testing.T) {
	ctx := context.Background()
	s := newSigner(t)
	ledger := newLedger()
	target := &initialisedTarget{memTarget: newTarget(), tenants: []string{"initech"}}
	sd := openTestSeed(t, s, testDoc(t))
	_, err := Apply(ctx, sd, ledger, target, "node-1")
	var want *ClusterInitialisedError
	if !errors.As(err, &want) || len(want.Tenants) != 1 || want.Tenants[0] != "initech" {
		t.Fatalf("err = %v, want *ClusterInitialisedError naming initech", err)
	}
	if target.calls != 0 || len(target.items) != 0 {
		t.Fatal("a refused seed wrote to the target")
	}
	if _, ok := ledger.kv[LedgerKey]; ok {
		t.Fatal("a refused seed left its claim")
	}

	// A lookup fault refuses too, and releases the claim.
	target.tenants, target.err = nil, errors.New("list failed")
	if _, err := Apply(ctx, sd, ledger, target, "node-1"); err == nil {
		t.Fatal("a tenant lookup fault was ignored")
	}
	if _, ok := ledger.kv[LedgerKey]; ok {
		t.Fatal("a refused seed left its claim")
	}

	// A cluster with only the system tenant takes the seed.
	target.err = nil
	if _, err := Apply(ctx, sd, ledger, target, "node-1"); err != nil {
		t.Fatal(err)
	}
	// Once claimed, the seed's own tenants never count against it.
	target.tenants = []string{"acme"}
	res, err := Apply(ctx, sd, ledger, target, "node-1")
	if err != nil || !res.Unchanged {
		t.Fatalf("restart = %v, %v; want Unchanged", res, err)
	}
}

func TestApplyIsAllOrNothing(t *testing.T) {
	ctx := context.Background()
	s := newSigner(t)
	sd := openTestSeed(t, s, testDoc(t))
	ledger, target := newLedger(), newTarget()
	target.failOn = Item{Kind: KindDatabase, Tenant: "globex", Name: "ledger"} // the last item

	_, err := Apply(ctx, sd, ledger, target, "node-1")
	var want *ApplyError
	if !errors.As(err, &want) || !want.RolledBack {
		t.Fatalf("err = %v, want rolled-back *ApplyError", err)
	}
	if len(target.items) != 0 || ledger.record(t) != nil {
		t.Fatalf("after rollback: items %v, ledger %+v", target.items, ledger.record(t))
	}

	// The released claim takes a retry, or a different seed.
	target.failOn = Item{}
	if _, err := Apply(ctx, sd, ledger, target, "node-2"); err != nil || len(target.items) != allItems {
		t.Fatalf("retry: %v, items %v", err, target.items)
	}
}

func TestApplyRollsBackWhenTheCommitFails(t *testing.T) {
	ctx := context.Background()
	s := newSigner(t)
	ledger, target := newLedger(), newTarget()
	// Fail the commit of the applied state only.
	ledger.failPut = func(v []byte) bool { return strings.Contains(string(v), `"state":"applied"`) }
	_, err := Apply(ctx, openTestSeed(t, s, testDoc(t)), ledger, target, "node-1")
	var want *ApplyError
	if !errors.As(err, &want) || want.Step != "commit" || !want.RolledBack {
		t.Fatalf("err = %v, want rolled-back commit *ApplyError", err)
	}
	if len(target.items) != 0 {
		t.Fatalf("items left after a failed commit: %v", target.items)
	}
}

func TestApplyResumesAClaimItsHolderLeft(t *testing.T) {
	ctx := context.Background()
	s := newSigner(t)
	sd := openTestSeed(t, s, testDoc(t))
	ledger, target := newLedger(), newTarget()
	target.failOn = Item{Kind: KindDatabase, Tenant: "globex", Name: "ledger"}
	target.failRemove = Item{Kind: KindTenant, Tenant: "acme"}

	_, err := Apply(ctx, sd, ledger, target, "node-1")
	var applyErr *ApplyError
	if !errors.As(err, &applyErr) || applyErr.RolledBack {
		t.Fatalf("err = %v, want a not-rolled-back *ApplyError", err)
	}
	rec := ledger.record(t)
	if rec == nil || rec.State != stateApplying || rec.Holder != "node-1" {
		t.Fatalf("claim after incomplete rollback: %+v", rec)
	}

	// Another node neither applies nor takes over the held claim.
	_, err = Apply(ctx, sd, ledger, target, "node-2")
	var inProgress *SeedInProgressError
	if !errors.As(err, &inProgress) {
		t.Fatalf("other holder: err = %v, want *SeedInProgressError", err)
	}
	// A different seed is still refused.
	doc := testDoc(t)
	doc.Tenants = doc.Tenants[:1]
	var mismatch *SeedMismatchError
	if _, err := Apply(ctx, openTestSeed(t, s, doc), ledger, target, "node-1"); !errors.As(err, &mismatch) {
		t.Fatalf("different seed: err = %v, want *SeedMismatchError", err)
	}

	// The holder's restart converges.
	target.failOn, target.failRemove = Item{}, Item{}
	res, err := Apply(ctx, sd, ledger, target, "node-1")
	if err != nil || res.Unchanged || len(target.items) != allItems {
		t.Fatalf("resume: %+v, %v, items %v", res, err, target.items)
	}
	if rec := ledger.record(t); rec.State != stateApplied || len(rec.Journal) != 0 {
		t.Fatalf("ledger after resume: %+v", rec)
	}
}

func TestApplyNeverRemovesAnItemItDidNotCreate(t *testing.T) {
	ctx := context.Background()
	s := newSigner(t)
	ledger, target := newLedger(), newTarget()
	pre := Item{Kind: KindDatabase, Tenant: "acme", Name: "orders"}
	target.items[pre] = true
	target.failOn = Item{Kind: KindTenant, Tenant: "globex"}

	_, err := Apply(ctx, openTestSeed(t, s, testDoc(t)), ledger, target, "node-1")
	var want *ApplyError
	if !errors.As(err, &want) || !want.RolledBack {
		t.Fatalf("err = %v, want rolled-back *ApplyError", err)
	}
	if len(target.items) != 1 || !target.items[pre] {
		t.Fatalf("items after rollback: %v, want only the pre-existing %v", target.items, pre)
	}
}

func TestApplyNeverRemovesAnItemWhoseEnsureFailsBecauseItExisted(t *testing.T) {
	ctx := context.Background()
	ledger, target := newLedger(), newTarget()
	// The role exists but differs from the seed: its Ensure fails.
	pre := Item{Kind: KindRole, Tenant: "acme", Name: "reader"}
	target.items[pre] = true
	target.failOn, target.failExisted = pre, true

	_, err := Apply(ctx, openTestSeed(t, newSigner(t), testDoc(t)), ledger, target, "node-1")
	var want *ApplyError
	if !errors.As(err, &want) || !want.RolledBack {
		t.Fatalf("err = %v, want rolled-back *ApplyError", err)
	}
	if !target.items[pre] || len(target.items) != 1 {
		t.Fatalf("items after rollback: %v, want only the pre-existing %v", target.items, pre)
	}
	for _, it := range target.removed {
		if it == pre {
			t.Fatalf("rollback removed the pre-existing %v", pre)
		}
	}
}

func TestApplyJournalsAProbedItemAsExistingBeforeItsEnsure(t *testing.T) {
	ctx := context.Background()
	ledger, mem := newLedger(), newTarget()
	target := probingTarget{mem}
	pre := Item{Kind: KindRole, Tenant: "acme", Name: "reader"}
	mem.items[pre] = true
	// The role's Ensure fails with a plain error; only the probe knows it
	// was there before the seed.
	mem.failOn = pre
	var journalled string
	mem.onEnsure = func(it Item) {
		if it != pre {
			return
		}
		for _, e := range ledger.record(t).Journal {
			if e.Item == pre {
				journalled = e.Status
			}
		}
	}

	_, err := Apply(ctx, openTestSeed(t, newSigner(t), testDoc(t)), ledger, target, "node-1")
	var want *ApplyError
	if !errors.As(err, &want) || !want.RolledBack {
		t.Fatalf("err = %v, want rolled-back *ApplyError", err)
	}
	if journalled != entryExisting {
		t.Fatalf("journal status of %v at its Ensure = %q, want %q", pre, journalled, entryExisting)
	}
	if !mem.items[pre] || len(mem.items) != 1 {
		t.Fatalf("items after rollback: %v, want only the pre-existing %v", mem.items, pre)
	}
}

func TestApplyResumeLeavesAnItemThatExistedBeforeItWasJournalled(t *testing.T) {
	ctx := context.Background()
	s := newSigner(t)
	sd := openTestSeed(t, s, testDoc(t))
	ledger, mem := newLedger(), newTarget()
	target := probingTarget{mem}
	// A crashed run of node-1 created the acme tenant; the reader role
	// already existed when the resumed run reaches it, and a later step
	// fails.
	tenant := Item{Kind: KindTenant, Tenant: "acme"}
	pre := Item{Kind: KindRole, Tenant: "acme", Name: "reader"}
	mem.items[tenant], mem.items[pre] = true, true
	raw, err := json.Marshal(ledgerRecord{Digest: sd.Digest, State: stateApplying, Holder: "node-1",
		Journal: []journalEntry{{Item: tenant, Status: entryIntended}}})
	if err != nil {
		t.Fatal(err)
	}
	ledger.set(LedgerKey, raw)
	mem.failOn = Item{Kind: KindTenant, Tenant: "globex"}

	_, err = Apply(ctx, sd, ledger, target, "node-1")
	var want *ApplyError
	if !errors.As(err, &want) || !want.RolledBack {
		t.Fatalf("err = %v, want rolled-back *ApplyError", err)
	}
	if mem.items[tenant] {
		t.Fatalf("the crashed run's tenant %v survived the rollback", tenant)
	}
	if !mem.items[pre] {
		t.Fatalf("rollback removed the pre-existing %v", pre)
	}
}

func TestApplyStopsWithoutRollbackWhenItsClaimChanges(t *testing.T) {
	ctx := context.Background()
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	ledger, target := newLedger(), newTarget()
	taken, err := json.Marshal(ledgerRecord{Digest: sd.Digest, State: stateApplying, Holder: "node-2"})
	if err != nil {
		t.Fatal(err)
	}
	// node-2 takes the claim over while node-1 creates the first role.
	target.onEnsure = func(it Item) {
		if it.Kind == KindRole {
			ledger.set(LedgerKey, taken)
		}
	}

	_, err = Apply(ctx, sd, ledger, target, "node-1")
	var lost *ClaimLostError
	if !errors.As(err, &lost) || lost.Holder != "node-1" {
		t.Fatalf("err = %v, want *ClaimLostError for node-1", err)
	}
	if len(target.removed) != 0 {
		t.Fatalf("a run that lost its claim removed %v", target.removed)
	}
	if rec := ledger.record(t); rec == nil || rec.Holder != "node-2" || rec.State != stateApplying {
		t.Fatalf("claim after the lost run = %+v, want node-2's, untouched", rec)
	}
}

func TestApplyRunsConcurrentCallsInOneProcessOneAtATime(t *testing.T) {
	ctx := context.Background()
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	// Unserialised, the calls would share node-1's claim and lose it to
	// each other (*ClaimLostError), and race on the target's map.
	ledger, target := newLedger(), newTarget()
	const calls = 8
	results := make(chan *Result, calls)
	errs := make(chan error, calls)
	var wg sync.WaitGroup
	for range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := Apply(ctx, sd, ledger, target, "node-1")
			if err != nil {
				errs <- err
				return
			}
			results <- res
		}()
	}
	wg.Wait()
	close(errs)
	close(results)
	for err := range errs {
		t.Fatalf("concurrent Apply: %v", err)
	}
	applied := 0
	for res := range results {
		if !res.Unchanged {
			applied++
		}
	}
	if applied != 1 || len(target.items) != allItems {
		t.Fatalf("applied by %d calls with %d items; want 1 with %d", applied, len(target.items), allItems)
	}
	if rec := ledger.record(t); rec == nil || rec.State != stateApplied {
		t.Fatalf("claim = %+v, want applied", rec)
	}
}

func TestApplyTakesOverAClaimOnlyFromTheNamedHolder(t *testing.T) {
	ctx := context.Background()
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	ledger, target := newLedger(), newTarget()
	// node-2 created acme and was replaced before it finished.
	created := Item{Kind: KindTenant, Tenant: "acme"}
	target.items[created] = true
	raw, err := json.Marshal(ledgerRecord{Digest: sd.Digest, State: stateApplying, Holder: "node-2",
		Journal: []journalEntry{{Item: created, Status: entryCreated}}})
	if err != nil {
		t.Fatal(err)
	}
	ledger.set(LedgerKey, raw)

	for _, opts := range [][]ApplyOption{nil, {TakeOverFrom("node-3")}} {
		var busy *SeedInProgressError
		if _, err := Apply(ctx, sd, ledger, target, "node-1", opts...); !errors.As(err, &busy) || busy.Holder != "node-2" {
			t.Fatalf("Apply with %d options: err = %v, want *SeedInProgressError naming node-2", len(opts), err)
		}
	}
	if target.calls != 0 {
		t.Fatalf("a refused takeover called the target %d times", target.calls)
	}

	res, err := Apply(ctx, sd, ledger, target, "node-1", TakeOverFrom("node-2"))
	if err != nil || res.Unchanged {
		t.Fatalf("takeover: res = %+v, err = %v", res, err)
	}
	if rec := ledger.record(t); rec == nil || rec.State != stateApplied || rec.Holder != "node-1" {
		t.Fatalf("claim after takeover = %+v, want applied by node-1", rec)
	}
	if len(target.items) != allItems {
		t.Fatalf("items after takeover = %d, want %d", len(target.items), allItems)
	}
}

func TestApplyRefusesASeedOpenDidNotVerify(t *testing.T) {
	ledger, target := newLedger(), newTarget()
	_, err := Apply(context.Background(), &Seed{Document: testDoc(t), Digest: "x"}, ledger, target, "node-1")
	var want *UnverifiedSeedError
	if !errors.As(err, &want) || ledger.writes != 0 || target.calls != 0 {
		t.Fatalf("err = %v, writes %d, calls %d", err, ledger.writes, target.calls)
	}
}
