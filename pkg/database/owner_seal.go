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

package database

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ---------------------------------------------------------------------------
// The owner-seal record and the unattended unseal (plan 2574 slice 4).
//
// A database barrier with a key reference is opened by this node through its
// key provider with no call from anyone. After a restart a barrier its owner
// sealed and one the restart sealed look the same, so where no cluster seal
// record says so the owner's seal is recorded in this node's own system store
// before the barrier is sealed, and only an authorized unseal removes it.
// While it is there, or cannot be read, the barrier stays sealed.
// ---------------------------------------------------------------------------

// ownerSealPrefix is the key prefix of the owner-seal records in the node's
// system store, followed by "<tenant>/<database>". It lies under "__sys:", so
// no listing returns a record and no user-facing KV call reaches one.
const ownerSealPrefix = "__sys:databases-owner-sealed/"

// ownerSealUnreadable is the key provider outcome of a sealed barrier whose
// owner-seal record cannot be read: it stays sealed and the provider is not
// asked, until its owner unseals it.
const ownerSealUnreadable = "owner-seal-unreadable"

// The wait between two unattended requests for one barrier doubles from
// unattendedRetryMin with each failure, up to unattendedRetryMax.
const (
	unattendedRetryMin = time.Second
	unattendedRetryMax = time.Minute
)

// errOwnerSealUndecodable is an owner-seal record that is present but does
// not decode. It keeps the barrier sealed.
var errOwnerSealUndecodable = errors.New("database: owner-seal record cannot be decoded")

// ownerSealRecord says who sealed the barrier, and when.
type ownerSealRecord struct {
	Principal       string    `json:"principal"`
	PrincipalTenant string    `json:"principal_tenant"`
	SealedAt        time.Time `json:"sealed_at"`
}

// ownerLocks orders, per barrier key, the owner's seal, an authorized unseal
// and the point where an unattended unseal applies a released key. The zero
// value is ready to use. An owner lock is taken before the registry's own
// locks, never after them.
type ownerLocks struct {
	mu      sync.Mutex
	entries map[string]*ownerLock
}

// ownerLock is one barrier's lock, kept while anyone holds or awaits it.
type ownerLock struct {
	mu   sync.Mutex
	refs int
}

// lock takes key's owner lock and returns its release, which must be called
// once.
func (o *ownerLocks) lock(key string) func() {
	o.mu.Lock()
	if o.entries == nil {
		o.entries = make(map[string]*ownerLock)
	}
	e, ok := o.entries[key]
	if !ok {
		e = &ownerLock{}
		o.entries[key] = e
	}
	e.refs++
	o.mu.Unlock()

	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		o.mu.Lock()
		if e.refs--; e.refs == 0 {
			delete(o.entries, key)
		}
		o.mu.Unlock()
	}
}

// keyedBarrier is a registered barrier whose configuration names a key
// reference: what the provider is asked for, how the last request ended, and
// its place in its own retries, so one the provider refuses holds up no other.
type keyedBarrier struct {
	name, tenantID string
	strategy       seal.StrategyID
	keyRef         string

	mu sync.Mutex
	// asked numbers the provider requests, and answered is the number of the
	// one last holds: a late answer never replaces that of a later request.
	asked, answered uint64
	last            *tenant.BarrierKeyProviderStatus
	// seals counts the owner's seals: an unattended unseal applies nothing
	// when the count moved while the provider was asked.
	seals uint64
	// inFlight, failures and next pace the unattended requests.
	inFlight bool
	failures int
	next     time.Time
}

// keyAttempt is one provider request, numbered and timed before it is made.
type keyAttempt struct {
	number uint64
	at     time.Time
}

// ask starts a provider request.
func (k *keyedBarrier) ask(now time.Time) keyAttempt {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.asked++
	return keyAttempt{number: k.asked, at: now.UTC().Truncate(time.Second)}
}

// answer records how the request a ended. Without a release the custody stays
// that of the last one.
func (k *keyedBarrier) answer(a keyAttempt, outcome seal.BarrierKeyOutcome, custody seal.Custody) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if a.number < k.answered {
		return
	}
	st := &tenant.BarrierKeyProviderStatus{Outcome: string(outcome), AttemptedAt: a.at}
	switch {
	case outcome == seal.BarrierKeyReleased:
		st.Custody = custody.String()
	case k.last != nil:
		st.Custody = k.last.Custody
	}
	k.answered, k.last = a.number, st
}

// status is a copy of the last request's outcome, nil until there is one.
func (k *keyedBarrier) status() *tenant.BarrierKeyProviderStatus {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.last == nil {
		return nil
	}
	st := *k.last
	return &st
}

// ownerSealed counts one seal by the owner.
func (k *keyedBarrier) ownerSealed() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.seals++
}

// generation is the count of the owner's seals.
func (k *keyedBarrier) generation() uint64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.seals
}

// begin reports whether an unattended request may be made at now, and marks
// it in flight.
func (k *keyedBarrier) begin(now time.Time) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.inFlight || now.Before(k.next) {
		return false
	}
	k.inFlight = true
	return true
}

// end settles the request begin marked: a failure sets the next wait, and
// anything else forgets the earlier ones.
func (k *keyedBarrier) end(now time.Time, failed bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.inFlight = false
	if !failed {
		k.failures, k.next = 0, time.Time{}
		return
	}
	k.failures++
	wait := unattendedRetryMax
	if shift := k.failures - 1; shift < 6 {
		wait = min(unattendedRetryMin<<shift, unattendedRetryMax)
	}
	k.next = now.Add(wait)
}

// retryNow drops the wait. A request in flight stays the only one.
func (k *keyedBarrier) retryNow() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.failures, k.next = 0, time.Time{}
}

// keyedBarrierOf returns the key reference state of the barrier under key,
// nil when its configuration names none.
func (m *DatabaseBarrierManager) keyedBarrierOf(key string) *keyedBarrier {
	m.keyedMu.Lock()
	defer m.keyedMu.Unlock()
	return m.keyed[key]
}

// nodeUnsealed runs when the node barrier opens: the barriers a node seal
// closed may be opened unattended again, and no earlier wait holds one up.
func (m *DatabaseBarrierManager) nodeUnsealed(context.Context) {
	m.nodeSealed.Store(false)
	m.keyedMu.Lock()
	defer m.keyedMu.Unlock()
	for _, k := range m.keyed {
		k.retryNow()
	}
}

// recordOwnerSeal writes the owner-seal record of the barrier under key. The
// owner lock is held.
func (m *DatabaseBarrierManager) recordOwnerSeal(ctx context.Context, key string) error {
	by := clusterseal.PrincipalFrom(ctx)
	data, err := json.Marshal(ownerSealRecord{
		Principal:       by.Name,
		PrincipalTenant: by.Tenant,
		SealedAt:        time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	return m.ownerSeals.Put(ctx, ownerSealPrefix+key, data)
}

// ownerSealed reports whether the owner sealed the barrier under key on this
// node and has not unsealed it since. A record that cannot be read or decoded
// is an error: the caller keeps the barrier sealed.
func (m *DatabaseBarrierManager) ownerSealed(ctx context.Context, key string) (bool, error) {
	data, err := m.ownerSeals.Get(ctx, ownerSealPrefix+key)
	switch {
	case errors.Is(err, seal.ErrSecretNotFound):
		return false, nil
	case err != nil:
		return false, err
	}
	var rec ownerSealRecord
	if err := json.Unmarshal(data, &rec); err != nil || rec.SealedAt.IsZero() {
		return false, errOwnerSealUndecodable
	}
	return true, nil
}

// removeOwnerSeal deletes the owner-seal record of the barrier under key. An
// absent one is removed already and writes nothing; one that cannot be read is
// deleted all the same, as what it says no longer matters. The owner lock is
// held.
func (m *DatabaseBarrierManager) removeOwnerSeal(ctx context.Context, key string) error {
	name := ownerSealPrefix + key
	if _, err := m.ownerSeals.Get(ctx, name); errors.Is(err, seal.ErrSecretNotFound) {
		return nil
	}
	if err := m.ownerSeals.Delete(ctx, name); err != nil && !errors.Is(err, seal.ErrSecretNotFound) {
		return err
	}
	return nil
}

// forgetOwnerSeal removes what the owner seals of a database that is gone
// left behind.
func (m *DatabaseBarrierManager) forgetOwnerSeal(ctx context.Context, dbName, tenantID string) error {
	key := barrierKey(dbName, tenantID)
	defer m.owners.lock(key)()
	return m.removeOwnerSeal(ctx, key)
}

// clearOwnerSeal ends the owner's seal of the barrier an authorized unseal
// just opened. A record that cannot be deleted seals the barrier again, so
// this node never serves a database whose record still says sealed. The owner
// lock is held.
func (m *DatabaseBarrierManager) clearOwnerSeal(ctx context.Context, key string) error {
	err := m.removeOwnerSeal(ctx, key)
	if err == nil {
		return nil
	}
	if serr := m.registry.SealTenant(key); serr != nil {
		m.logger.Error("database barrier could not be sealed again after its owner-seal record was kept",
			slog.String("barrier", key), slog.Any("error", serr))
	}
	return err
}

// SealOwned seals the barrier of tenantID's dbName for its owner, on this node
// only, by running sealFn, which seals it (SealAuthorized) and marks its
// database. The seal is recorded in the node's system store first, so a
// restart does not undo it: a record that cannot be written leaves the barrier
// as it is and is returned. The caller holds the owner's authority.
func (m *DatabaseBarrierManager) SealOwned(ctx context.Context, dbName, tenantID string, sealFn func() error) error {
	key := barrierKey(dbName, tenantID)
	defer m.owners.lock(key)()
	if _, err := m.registry.GetTenant(key); err != nil {
		return &BarrierSealError{Name: dbName, Err: err}
	}
	if err := m.recordOwnerSeal(ctx, key); err != nil {
		return &BarrierSealError{Name: dbName, Err: err}
	}
	if k := m.keyedBarrierOf(key); k != nil {
		k.ownerSealed()
	}
	err := sealFn()
	if err == nil {
		return nil
	}
	// A barrier the failure left open is not sealed by its owner.
	if st, serr := m.registry.TenantStatus(key); serr == nil && !st.Sealed {
		if rerr := m.removeOwnerSeal(ctx, key); rerr != nil {
			m.logger.Error("owner-seal record of a database barrier that did not seal could not be removed",
				slog.String("barrier", key), slog.Any("error", rerr))
		}
	}
	return err
}

// staysSealed is the manager's unseal gate (seal.WithTenantUnsealGate): the
// node unseal leaves a database sealed when its cluster seal record refuses
// it, or its owner sealed it here, or its owner-seal record cannot be read. It
// runs under the registry's seal lock, so it takes no owner lock.
func (m *DatabaseBarrierManager) staysSealed(key string) bool {
	if m.clusterRefuses(key) {
		return true
	}
	sealed, err := m.ownerSealed(context.Background(), key)
	if err != nil {
		m.logger.Warn("database barrier stays sealed: its owner-seal record cannot be read",
			slog.String("barrier", key), slog.Any("error", err))
	}
	return sealed || err != nil
}

// clusterRefuses reports whether the gate SetUnsealGate installed refuses the
// barrier under key; false without one.
func (m *DatabaseBarrierManager) clusterRefuses(key string) bool {
	refuses := m.refuses.Load()
	return refuses != nil && (*refuses)(splitBarrierKey(key))
}

// unsealUnattended opens the sealed barrier of tenantID's dbName through the
// key provider with no caller, and runs opened once it is open. The provider
// is not asked for a barrier that names no key reference, that is open, that
// the node's, the cluster's or its owner's seal keeps sealed, that is being
// asked about, or that waits after a failure: all answer nil. Every failure
// leaves the barrier sealed; the next poll asks again once the wait is over.
// sealed undoes opened when the barrier may not stay open.
func (m *DatabaseBarrierManager) unsealUnattended(ctx context.Context, dbName, tenantID string, opened, sealed func()) error {
	key := barrierKey(dbName, tenantID)
	k := m.keyedBarrierOf(key)
	if k == nil || m.keepsClosed(key) {
		return nil
	}
	if st, err := m.registry.TenantStatus(key); err != nil || !st.Sealed {
		return err
	}
	// The count is taken before the record is read: an owner seal between the
	// two is seen by one or the other.
	seals := k.generation()
	if held, err := m.ownerSealed(ctx, key); err != nil || held {
		return err
	}
	if !k.begin(m.now()) {
		return nil
	}
	err := m.openUnattended(ctx, key, k, seals, opened, sealed)
	k.end(m.now(), err != nil)
	return err
}

// keepsClosed reports whether a seal of the node, or the cluster's record of
// the barrier under key, forbids an unseal nobody authorized.
func (m *DatabaseBarrierManager) keepsClosed(key string) bool {
	return m.nodeSealed.Load() || m.registry.SystemBarrier().IsSealed() || m.clusterRefuses(key)
}

// openUnattended asks the provider outside the owner lock and applies its
// release under it, unless a seal came meanwhile: the key is then discarded.
func (m *DatabaseBarrierManager) openUnattended(ctx context.Context, key string, k *keyedBarrier, seals uint64, opened, sealed func()) error {
	attempt := k.ask(m.now())
	strategy, err := m.releaseKey(ctx, k, attempt)
	if err != nil {
		return err
	}
	defer m.owners.lock(key)()
	if k.generation() != seals || m.keyedBarrierOf(key) != k || m.keepsClosed(key) {
		return nil
	}
	if held, err := m.ownerSealed(ctx, key); err != nil || held {
		return err
	}
	if err := m.registry.UnsealTenantWithStrategy(ctx, key, strategy, seal.Credentials{}); err != nil {
		if errors.Is(err, seal.ErrAlreadyUnsealed) {
			return nil
		}
		return m.keyUseFailure(k, attempt, err)
	}
	opened()
	// A node seal, and a cluster seal another node recorded, take no owner
	// lock: one that landed as the key was applied closes the barrier again.
	// One that lands after this check finds the barrier open and seals it.
	if m.keepsClosed(key) {
		err := m.registry.SealTenant(key)
		sealed()
		return err
	}
	m.logger.Info("database barrier unsealed by its key provider", slog.String("barrier", key))
	return nil
}
