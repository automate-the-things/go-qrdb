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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// ProvisioningReconcileAge is how long a tenant record may stay
// StatusProvisioning before ReconcileProvisioning undoes it. A create binds
// its first admin in one call, well inside this bound, so a record older
// than it belongs to a create that never finished (the node stopped between
// the commit and the bind). A younger record may be a create still in
// flight and is left alone.
const ProvisioningReconcileAge = 10 * time.Minute

// ProvisioningImportReconcileAge is how long a StatusProvisioning tenant
// that already owns databases is left alone. Only an import creates
// databases under a tenant before its activation, and an import runs for up
// to its own bound (service.TenantImportTimeout plus its undo), well past
// ProvisioningReconcileAge; a record older than this belongs to an import
// the node stopped in the middle of, whose undo never ran.
const ProvisioningImportReconcileAge = time.Hour

// ProvisioningDatabaseDropper drops a database an unfinished import created
// under a tenant that was never activated, so ReconcileProvisioning can undo
// the tenant record (which refuses while databases remain).
//
// ProvisioningImplicitDatabases names the databases the tenant holds content
// in without a catalog record (its implicit default database, and the
// shared SQL databases): an import restoring only those leaves no catalog
// record, so the reconcile asks for them to recognise it as an import.
type ProvisioningDatabaseDropper interface {
	DropProvisioningDatabase(ctx context.Context, tenantID, name string) error
	ProvisioningImplicitDatabases(ctx context.Context, tenantID string) ([]string, error)
}

// ProvisioningDropWiring is implemented by the tenant services that take a
// ProvisioningDatabaseDropper; qrdbd installs the tenant transfer store.
type ProvisioningDropWiring interface {
	SetProvisioningDatabaseDropper(d ProvisioningDatabaseDropper)
}

// errProvisioningImportInFlight marks a provisioning tenant whose databases
// may belong to an import still running: reconcile skips it this pass.
var errProvisioningImportInFlight = errors.New("tenant: provisioning tenant's import may still be running")

// provisioningClaimHeldError is the in-flight refusal (it unwraps to
// errProvisioningImportInFlight) of a record another pass holds an
// unexpired cleanup claim on: the scheduler retries it once the claim
// lapses, not at the record's import age, which may be long past.
type provisioningClaimHeldError struct {
	until time.Time
}

func (e *provisioningClaimHeldError) Error() string {
	return fmt.Sprintf("%v: another reconcile pass holds its cleanup claim until %s",
		errProvisioningImportInFlight, e.until.Format(time.RFC3339Nano))
}

func (e *provisioningClaimHeldError) Unwrap() error { return errProvisioningImportInFlight }

// provisioningSkipRetry is when reconcile retries a record it skipped as
// in flight: at the lapse of another pass's claim on it, else at its import
// age; never sooner than provisioningRetryBase from now, so a deadline
// already past (an abandoned import whose record still changes, a claim
// lapsing as it is read) does not re-run the pass at once, again and again.
func provisioningSkipRetry(err error, created, now time.Time) time.Time {
	at := created.Add(ProvisioningImportReconcileAge)
	var held *provisioningClaimHeldError
	if errors.As(err, &held) {
		at = held.until
	}
	if floor := now.Add(provisioningRetryBase); at.Before(floor) {
		return floor
	}
	return at
}

// provisioningRecordSwap commits a mutation against a tenant's record (the
// service's swapRecord): reconcile claims an unfinished create through it.
type provisioningRecordSwap func(ctx context.Context, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error)

// ProvisioningCleanupClaimTTL is how long one renewal of a reconcile pass's
// cleanup claim (TenantInfo.CleanupClaim) excludes every other pass. The
// pass holds the claim across each drop and the undo (provisioningClaim.hold):
// a heartbeat renews it until the drop or undo has returned, each
// destructive write re-takes it first (CheckProvisioningFence), and a drop
// or undo that fails keeps it until it lapses, so no other pass can finish
// the cleanup, and no new tenant can take the released id, while a drop or
// undo of this pass may still act.
var ProvisioningCleanupClaimTTL = 5 * time.Minute

// provisioningClaimMargin is how often a held claim's heartbeat renews it.
func provisioningClaimMargin() time.Duration { return ProvisioningCleanupClaimTTL / 5 }

// ProvisioningCleanupClaim is the exclusive hold one reconcile pass has on
// an unfinished create's record while it drops the create's databases and
// undoes it (provisioningClaim). Another pass refuses to start cleanup
// while a claim of a different holder is unexpired.
type ProvisioningCleanupClaim struct {
	// Holder is the claiming pass's random token.
	Holder string `json:"holder"`

	// Until is when the claim lapses unless its holder renews it.
	Until time.Time `json:"until"`
}

// tenantInfoFields is TenantInfo without its methods, so the stored form
// below can embed it without recursing into a custom codec.
type tenantInfoFields TenantInfo

// tenantRecordJSON is a tenant record's stored form: TenantInfo's fields,
// plus the reconcile pass's cleanup claim, which TenantInfo keeps
// unexported (internal state, not part of the tenant's API).
type tenantRecordJSON struct {
	*tenantInfoFields
	CleanupClaim *ProvisioningCleanupClaim `json:"cleanup_claim,omitempty"`
	Importing    bool                      `json:"importing,omitempty"`
}

// marshalTenantRecord encodes info as it is stored, its cleanup claim
// included.
func marshalTenantRecord(info *TenantInfo) ([]byte, error) {
	return json.Marshal(tenantRecordJSON{tenantInfoFields: (*tenantInfoFields)(info), CleanupClaim: info.cleanupClaim, Importing: info.importing})
}

// unmarshalTenantRecord decodes a stored tenant record into info, its
// cleanup claim included.
func unmarshalTenantRecord(data []byte, info *TenantInfo) error {
	rec := tenantRecordJSON{tenantInfoFields: (*tenantInfoFields)(info)}
	if err := json.Unmarshal(data, &rec); err != nil {
		return err
	}
	info.cleanupClaim = rec.CleanupClaim
	info.importing = rec.Importing
	return nil
}

// provisioningClaim is one reconcile pass's hold on the provisioning record
// it read. Each renew commits a no-op swap that requires the record to be
// that same incarnation (its CreatedAt), still StatusProvisioning, and,
// after the first renewal, unchanged since this pass's last one (its
// UpdatedAt, which every swap moves). It also stamps the record with this
// pass's exclusive CleanupClaim, refused while another pass's claim is
// unexpired, so only one pass at a time drops the create's databases or
// undoes it, and the id cannot be released to a new tenant while this pass
// may still act. Another pass's live claim, an import's activation, or a
// new tenant on the released id each fail the next renew, and the pass
// skips the tenant (errProvisioningImportInFlight): it never drops a
// database or undoes a record it did not hold. Every drop and the undo run
// under hold, which keeps the claim until they have returned (and, when
// they fail, until it lapses) and fences each of their writes on it.
// Without a swap (a store with no guarded swap wired) the pass runs
// unclaimed, as before.
//
// The undo itself deletes the record it is claimed on, after writing the
// incarnation's undone tombstone: from then on the tombstone is the fence
// (the id is not reused until the teardown is done and acknowledged), so a
// renew that finds the record gone and that incarnation's undone tombstone
// in its place hands the claim over to it (transferred) instead of
// cancelling the teardown that is running under it.
type provisioningClaim struct {
	swap       provisioningRecordSwap
	tombstones tombstoneReader
	id         string
	created    time.Time
	// mu guards held, until, lost and unsettled: hold's heartbeat and
	// fence renew the claim while its op runs.
	mu          sync.Mutex
	held        time.Time
	token       string
	until       time.Time
	lost        bool
	unsettled   bool
	transferred bool
}

// provisioningFenceKey carries a held claim's fence in a drop's context.
type provisioningFenceKey struct{}

// withProvisioningFence returns ctx carrying fence.
func withProvisioningFence(ctx context.Context, fence func(context.Context) error) context.Context {
	return context.WithValue(ctx, provisioningFenceKey{}, fence)
}

// CheckProvisioningFence is called by a ProvisioningDatabaseDropper right
// before each destructive write: under a reconcile pass's cleanup claim it
// re-takes the claim on the tenant incarnation the pass read and refuses
// (an error wrapping the in-flight refusal, or the store's error) once the
// claim is lost, so a drop that outlived its claim writes nothing more. A
// context with no claim (a store with no guarded swap) passes.
func CheckProvisioningFence(ctx context.Context) error {
	fence, _ := ctx.Value(provisioningFenceKey{}).(func(context.Context) error)
	if fence == nil {
		return nil
	}
	return fence(ctx)
}

// renew re-takes the claim; see provisioningClaim.
func (c *provisioningClaim) renew(ctx context.Context) error {
	if c.swap == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.transferred {
		return c.checkTombstone(ctx)
	}
	if c.token == "" {
		var raw [16]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return fmt.Errorf("tenant: reconcile claim token for tenant %s: %w", c.id, err)
		}
		c.token = hex.EncodeToString(raw[:])
	}
	until := time.Now().Add(ProvisioningCleanupClaimTTL)
	info, err := c.swap(ctx, c.id, func(info *TenantInfo) (func(error), error) {
		if info.Status != StatusProvisioning || !info.CreatedAt.Equal(c.created) ||
			(!c.held.IsZero() && !info.UpdatedAt.Equal(c.held)) {
			return nil, errProvisioningImportInFlight
		}
		if cl := info.cleanupClaim; cl != nil && cl.Holder != c.token && time.Now().Before(cl.Until) {
			return nil, &provisioningClaimHeldError{until: cl.Until}
		}
		info.cleanupClaim = &ProvisioningCleanupClaim{Holder: c.token, Until: until}
		return nil, nil
	})
	if errors.Is(err, ErrTenantNotFound) {
		return c.transferToTombstone(ctx)
	}
	if err != nil {
		return err
	}
	c.held = info.UpdatedAt
	c.until = until
	return nil
}

// transferToTombstone is renew's answer to a record that is gone: when
// the incarnation the claim was taken on has its undone tombstone, written
// by the undo running under this pass's claim (the tombstone's
// CleanupHolder is this pass's token, which it had committed on the record
// at least once), the tombstone fences the id from here on, so the claim
// is transferred to it. Anything else (no tombstone, another incarnation's,
// another pass's undo, a deleted tenant's, or a pass that never held the
// claim) is a lost claim. c.mu is held.
func (c *provisioningClaim) transferToTombstone(ctx context.Context) error {
	if c.tombstones == nil || c.token == "" || c.held.IsZero() {
		return errProvisioningImportInFlight
	}
	if err := c.checkTombstone(ctx); err != nil {
		return err
	}
	c.transferred = true
	return nil
}

// checkTombstone requires the id's tombstone to be the undone tombstone of
// the incarnation the claim was taken on, written under this pass's claim:
// a transferred claim is re-checked against it on every renewal, so once
// the tombstone is released (and the id possibly reused) the claim is
// lost and the teardown's fence refuses. c.mu is held.
func (c *provisioningClaim) checkTombstone(ctx context.Context) error {
	ts, present, err := readTombstone(ctx, c.tombstones, c.id)
	if err != nil {
		return err
	}
	if !present || !ts.Undone() || !ts.CreatedAt.Equal(c.created) || ts.CleanupHolder != c.token {
		return errProvisioningImportInFlight
	}
	return nil
}

// hold runs op while the claim is held, and holds it until op has
// returned: a heartbeat renews the claim every provisioningClaimMargin, so
// it never lapses under an op that is still acting, whether or not op
// honours its context. op runs under a context carrying the claim's fence
// (CheckProvisioningFence): a destructive step calls it right before it
// writes, and it re-takes the claim on the same incarnation, refusing once
// the claim is lost. A lost claim (the record changed incarnation, left
// StatusProvisioning, or another holder took it) also cancels op's
// context. An op that fails leaves its outcome unsettled (a write it
// proposed may still apply), so the claim is then kept on the record until
// it lapses, a full TTL after its last renewal: no other pass finishes the
// cleanup, and no new tenant takes the id, while that write may land.
// Without a swap the pass holds no claim and op runs on ctx with no fence.
func (c *provisioningClaim) hold(ctx context.Context, op func(context.Context) error) error {
	if c.swap == nil {
		return op(ctx)
	}
	if err := c.renew(ctx); err != nil {
		return err
	}
	octx, cancel := context.WithCancel(ctx)
	defer cancel()
	fence := func(fctx context.Context) error {
		if c.isLost() {
			return fmt.Errorf("tenant: reconcile claim on tenant %s lost: %w", c.id, errProvisioningImportInFlight)
		}
		if err := c.renew(fctx); err != nil {
			if errors.Is(err, errProvisioningImportInFlight) {
				c.markLost()
				cancel()
			}
			return err
		}
		return nil
	}
	stop := make(chan struct{})
	var beat sync.WaitGroup
	beat.Add(1)
	go func() {
		defer beat.Done()
		ticker := time.NewTicker(provisioningClaimMargin())
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
			// A transient failure is retried on the next tick; the claim
			// still has most of its TTL left. A claim that lapsed without
			// a renewal, or was taken, is lost.
			err := c.renew(context.WithoutCancel(ctx))
			if errors.Is(err, errProvisioningImportInFlight) || (err != nil && !time.Now().Before(c.lapse())) {
				c.markLost()
				cancel()
				return
			}
		}
	}()
	err := op(withProvisioningFence(octx, fence))
	close(stop)
	beat.Wait()
	if err != nil {
		c.mu.Lock()
		c.unsettled = true
		c.mu.Unlock()
	}
	return err
}

// lapse is when the claim lapses unless renewed.
func (c *provisioningClaim) lapse() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.until
}

// markLost records that the claim is no longer this pass's.
func (c *provisioningClaim) markLost() {
	c.mu.Lock()
	c.lost = true
	c.mu.Unlock()
}

// isLost reports whether the claim was lost.
func (c *provisioningClaim) isLost() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lost
}

// release clears this pass's claim when the record still carries it, so a
// pass that skipped the tenant (an import still in flight) or failed does
// not hold the next pass off for the claim's TTL. A record that is gone
// (the undo ran) or no longer this pass's is left alone.
func (c *provisioningClaim) release(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.swap == nil || c.token == "" || c.unsettled {
		return nil
	}
	_, err := c.swap(ctx, c.id, func(info *TenantInfo) (func(error), error) {
		if info.cleanupClaim == nil || info.cleanupClaim.Holder != c.token {
			return nil, errProvisioningImportInFlight
		}
		info.cleanupClaim = nil
		return nil, nil
	})
	if err == nil || errors.Is(err, ErrTenantNotFound) || errors.Is(err, errProvisioningImportInFlight) {
		return nil
	}
	return fmt.Errorf("tenant: release reconcile claim on tenant %s: %w", c.id, err)
}

// initialStatus is the status CreateTenant commits a new record in: a create
// that binds a first admin commits StatusProvisioning, which auth refuses
// until the binder succeeds; the exempt create (no binder) commits
// StatusActive.
func initialStatus(binder FirstAdminBinder) Status {
	if binder == nil {
		return StatusActive
	}
	return StatusProvisioning
}

// activateProvisioned is the record mutation that ends a create: it moves a
// StatusProvisioning record to StatusActive. A record in any other status
// is refused with *StatusTransitionError: it is not the create's to
// activate (ReconcileProvisioning undid it, or it was never provisioning).
func activateProvisioned(info *TenantInfo) (func(error), error) {
	if info.Status != StatusProvisioning {
		return nil, &StatusTransitionError{TenantID: info.ID, From: info.Status, To: StatusActive}
	}
	info.Status = StatusActive
	info.importing = false
	return nil, nil
}

// activate moves tenantID's record from StatusProvisioning to StatusActive,
// committed against the record it read (swapRecord).
func (s *TenantService) activate(ctx context.Context, tenantID string) (*TenantInfo, error) {
	return s.swapRecord(ctx, tenantID, activateProvisioned)
}

// activate moves tenantID's record from StatusProvisioning to StatusActive.
// See TenantService.activate.
func (s *kvTenantService) activate(ctx context.Context, tenantID string) (*TenantInfo, error) {
	return s.swapRecord(ctx, tenantID, activateProvisioned)
}

// TenantActivationError is the Cause of a *FirstAdminBindError when the
// binder succeeded but the record could not be moved from
// StatusProvisioning to StatusActive. The create is undone as for a binder
// failure.
type TenantActivationError struct {
	// TenantID is the tenant whose activation failed.
	TenantID string

	// Err is the store's or the transition's error.
	Err error
}

// Error implements error.
func (e *TenantActivationError) Error() string {
	return "tenant: activate tenant " + e.TenantID + " after binding its first admin: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *TenantActivationError) Unwrap() error { return e.Err }

// ProvisioningReconcileError reports the ids ReconcileProvisioning could not
// undo. The pass goes on past each one, so the error carries them all.
type ProvisioningReconcileError struct {
	// Failed maps each tenant id to the error its undo returned.
	Failed map[string]error
}

// Error implements error.
func (e *ProvisioningReconcileError) Error() string {
	errs := make([]error, 0, len(e.Failed))
	for id, err := range e.Failed {
		errs = append(errs, errors.New(id+": "+err.Error()))
	}
	return "tenant: undo unfinished creates: " + errors.Join(errs...).Error()
}

// Unwrap returns every tenant's undo error, so errors.Is and errors.As
// reach each cause.
func (e *ProvisioningReconcileError) Unwrap() []error {
	errs := make([]error, 0, len(e.Failed))
	for _, err := range e.Failed {
		errs = append(errs, err)
	}
	return errs
}

// provisioningReconcileAge is how old info's StatusProvisioning record must
// be before the reconcile acts on it: a tenant import's record
// (WithProvisioningImport) gets the import's age, a create's the create's.
func provisioningReconcileAge(info *TenantInfo) time.Duration {
	if info.importing {
		return ProvisioningImportReconcileAge
	}
	return ProvisioningReconcileAge
}

// reconcileProvisioning undoes every tenant record list returns that is
// still StatusProvisioning and was created at least its reconcile age
// (provisioningReconcileAge) before now, through undo (the service's UndoCreateTenant, the same undo a
// failed bind runs, so the id is retired as for any undone create). It
// returns the ids it undid; a failed undo is collected in
// *ProvisioningReconcileError and the pass goes on.
func reconcileProvisioning(ctx context.Context, logger *slog.Logger, list func(context.Context) ([]TenantInfo, error), undo func(context.Context, string) error, now time.Time) ([]string, time.Time, error) {
	infos, err := list(ctx)
	if err != nil {
		return nil, time.Time{}, err
	}
	// next is when the earliest record this pass skipped comes of age.
	var next time.Time
	later := func(at time.Time) {
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	var undone []string
	var failed map[string]error
	for i := range infos {
		info := &infos[i]
		if info.Status != StatusProvisioning {
			continue
		}
		if age := provisioningReconcileAge(info); now.Sub(info.CreatedAt) < age {
			later(info.CreatedAt.Add(age))
			continue
		}
		if err := undo(ctx, info.ID); err != nil {
			if errors.Is(err, errProvisioningImportInFlight) {
				later(provisioningSkipRetry(err, info.CreatedAt, now))
				continue
			}
			if failed == nil {
				failed = make(map[string]error)
			}
			failed[info.ID] = err
			logger.Error("tenant reconcile: undoing a create whose first admin was never bound failed",
				slog.String("tenant_id", info.ID), slog.Any("error", err))
			continue
		}
		logger.Warn("tenant reconcile: undid a create whose first admin was never bound",
			slog.String("tenant_id", info.ID), slog.Time("created_at", info.CreatedAt))
		undone = append(undone, info.ID)
	}
	if failed != nil {
		return undone, next, &ProvisioningReconcileError{Failed: failed}
	}
	return undone, next, nil
}

// ReconcileProvisioning undoes every create whose first admin was never
// bound: a record still StatusProvisioning ProvisioningReconcileAge after
// its creation. It runs at the start of ReconcileDeletedTenants, so at boot
// and on every pass of that reconcile. It returns the ids it undid.
//
// A record the pass skips (a create or an import that may still be running)
// schedules another pass for when it comes of age, so an interrupted create
// is undone then even if nothing else triggers a pass (provisioningRetry).
func (s *TenantService) ReconcileProvisioning(ctx context.Context) ([]string, error) {
	now := time.Now().UTC()
	undone, next, err := s.reconcileProvisioningWith(ctx, s.logger, s.ListTenants, s.UndoCreateTenant, now, s.swapRecord, s.store.Get)
	next = s.provisioningRetry.backoff(next, now, err)
	s.provisioningRetry.arm(s.logger, next, now, s.ReconcileProvisioning)
	return undone, err
}

// ReconcileProvisioning undoes every create whose first admin was never
// bound. See TenantService.ReconcileProvisioning.
func (s *kvTenantService) ReconcileProvisioning(ctx context.Context) ([]string, error) {
	now := time.Now().UTC()
	undone, next, err := s.reconcileProvisioningWith(ctx, s.logger, s.ListTenants, s.UndoCreateTenant, now, s.swapRecord, s.store.Get)
	next = s.provisioningRetry.backoff(next, now, err)
	s.provisioningRetry.arm(s.logger, next, now, s.ReconcileProvisioning)
	return undone, err
}

// ProvisioningRetryStopper is implemented by the tenant services that
// schedule provisioning reconcile retries; the node stops them at shutdown
// so no retry outlives it.
type ProvisioningRetryStopper interface {
	StopProvisioningRetry()
}

// StopProvisioningRetry implements ProvisioningRetryStopper: it cancels the
// scheduled reconcile retry, waits for a running one, and schedules no
// more.
func (t *teardownSeams) StopProvisioningRetry() { t.provisioningRetry.stop() }

// SetProvisioningDatabaseDropper implements ProvisioningDropWiring.
func (t *teardownSeams) SetProvisioningDatabaseDropper(d ProvisioningDatabaseDropper) {
	t.provisioningDropper = d
}

// reconcileProvisioningWith runs reconcileProvisioning with an undo that
// first clears what an unfinished import left: a provisioning tenant that
// owns databases is skipped while its import may still be running, and
// once older than ProvisioningImportReconcileAge its databases are dropped
// before the record is undone. Without a lister or dropper the undo runs as
// before (and refuses a tenant whose databases remain).
func (t *teardownSeams) reconcileProvisioningWith(ctx context.Context, logger *slog.Logger,
	list func(context.Context) ([]TenantInfo, error), undo func(context.Context, string) error, now time.Time,
	swap provisioningRecordSwap, tombstones tombstoneReader,
) ([]string, time.Time, error) {
	listed := make(map[string]TenantInfo)
	seen := func(ctx context.Context) ([]TenantInfo, error) {
		infos, err := list(ctx)
		for i := range infos {
			listed[infos[i].ID] = infos[i]
		}
		return infos, err
	}
	clearThenUndo := func(ctx context.Context, id string) error {
		claim := &provisioningClaim{swap: swap, tombstones: tombstones, id: id, created: listed[id].CreatedAt}
		defer func() {
			if err := claim.release(ctx); err != nil {
				logger.Warn("tenant reconcile: releasing the cleanup claim failed; it lapses on its own",
					slog.String("tenant_id", id), slog.Any("error", err))
			}
		}()
		return t.clearThenUndoClaimed(ctx, logger, claim, listed[id].CreatedAt, undo, now)
	}
	return reconcileProvisioning(ctx, logger, seen, clearThenUndo, now)
}

// clearThenUndoClaimed drops the databases of the unfinished create claim
// holds and undoes it, holding the claim across each step
// (provisioningClaim.hold).
func (t *teardownSeams) clearThenUndoClaimed(ctx context.Context, logger *slog.Logger, claim *provisioningClaim,
	created time.Time, undo func(context.Context, string) error, now time.Time,
) error {
	id := claim.id
	undoClaimed := func() error {
		return claim.hold(ctx, func(uctx context.Context) error { return undo(uctx, id) })
	}
	if err := claim.renew(ctx); err != nil {
		return err
	}
	if t.databases == nil {
		return undoClaimed()
	}
	names, err := t.databases.TenantDatabases(ctx, id)
	if err != nil {
		return err
	}
	// An import restoring only implicit databases owns no catalog
	// record; the content it wrote marks it as an import all the same,
	// so it gets the import's age and its content is cleared.
	if t.provisioningDropper != nil {
		implicit, err := t.provisioningDropper.ProvisioningImplicitDatabases(ctx, id)
		if err != nil {
			return err
		}
		for _, name := range implicit {
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
	}
	if len(names) == 0 {
		return undoClaimed()
	}
	if now.Sub(created) < ProvisioningImportReconcileAge {
		return errProvisioningImportInFlight
	}
	if t.provisioningDropper != nil {
		for _, name := range names {
			// Each drop renews the exclusive claim and runs under its
			// deadline: no other pass can finish the cleanup, and no new
			// tenant can take the id, while this drop may still act.
			if err := t.dropClaimed(ctx, claim, name); err != nil {
				return err
			}
		}
		logger.Warn("tenant reconcile: dropped the databases of an import that never finished",
			slog.String("tenant_id", id), slog.Any("databases", names))
	}
	return undoClaimed()
}

// dropClaimed drops the database name of claim's tenant while holding the
// claim (provisioningClaim.hold).
func (t *teardownSeams) dropClaimed(ctx context.Context, claim *provisioningClaim, name string) error {
	return claim.hold(ctx, func(dctx context.Context) error {
		return t.provisioningDropper.DropProvisioningDatabase(dctx, claim.id, name)
	})
}

// provisioningRetry re-runs the provisioning reconcile when the earliest
// record a pass skipped comes of age. Without it a record skipped at boot
// (an import interrupted shortly before a restart) waits for a pass that
// nothing may trigger: the tombstone watch sees no event for it.
//
// Its passes run under a context of its own, which stop cancels: a node
// that shuts down stops the scheduled pass, waits for a running one, and
// arms no more (StopProvisioningRetry).
type provisioningRetry struct {
	mu    sync.Mutex
	timer *time.Timer
	at    time.Time
	// ctx is the context retry passes run under; cancel ends it at stop.
	ctx     context.Context
	cancel  context.CancelFunc
	stopped bool
	running sync.WaitGroup
	// failures counts the consecutive passes that failed, for backoff.
	failures int
}

// Provisioning reconcile retry backoff after a failed pass: the first retry
// waits provisioningRetryBase, each later one twice the last, up to
// provisioningRetryMax.
const (
	provisioningRetryBase = 30 * time.Second
	provisioningRetryMax  = 10 * time.Minute
)

// backoff returns when the next pass runs: next (the earliest skipped
// record's age), or, when this pass failed (err, a listing, a view or a
// revoke failure), no later than a bounded backoff from now, so a transient
// failure never consumes the only scheduled retry. A pass that succeeds
// resets the backoff.
func (r *provisioningRetry) backoff(next, now time.Time, err error) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		r.failures = 0
		return next
	}
	delay := provisioningRetryBase
	for i := 0; i < r.failures && delay < provisioningRetryMax; i++ {
		delay *= 2
	}
	delay = min(delay, provisioningRetryMax)
	r.failures++
	at := now.Add(delay)
	if next.IsZero() || at.Before(next) {
		return at
	}
	return next
}

// arm schedules run for at (zero: nothing to wait for), unless a pass is
// already scheduled no later. The pass runs on a background context; its
// failure is logged, and a record it skips again re-arms the retry.
func (r *provisioningRetry) arm(logger *slog.Logger, at, now time.Time, run func(context.Context) ([]string, error)) {
	if at.IsZero() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return
	}
	if r.timer != nil && !r.at.After(at) {
		return
	}
	if r.timer != nil {
		r.timer.Stop()
	}
	if r.ctx == nil {
		r.ctx, r.cancel = context.WithCancel(context.Background())
	}
	r.at = at
	// A second's slack puts the pass strictly past the record's age.
	r.timer = time.AfterFunc(at.Sub(now)+time.Second, func() {
		r.mu.Lock()
		r.timer, r.at = nil, time.Time{}
		if r.stopped {
			r.mu.Unlock()
			return
		}
		ctx := r.ctx
		r.running.Add(1)
		r.mu.Unlock()
		defer r.running.Done()
		reconcileProvisioningFirst(ctx, logger, run)
	})
}

// stop cancels the scheduled pass and the context of a running one, waits
// for that pass to return, and arms no more passes.
func (r *provisioningRetry) stop() {
	r.mu.Lock()
	r.stopped = true
	if r.timer != nil {
		r.timer.Stop()
		r.timer, r.at = nil, time.Time{}
	}
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Unlock()
	r.running.Wait()
}

// reconcileProvisioningFirst runs ReconcileProvisioning ahead of the residue
// pass of ReconcileDeletedTenants, so the residue of a create it undoes is
// reclaimed in the same pass. Its failure is logged, not returned: the
// residue pass does not depend on it, and the next pass retries it.
func reconcileProvisioningFirst(ctx context.Context, logger *slog.Logger, run func(context.Context) ([]string, error)) {
	if _, err := run(ctx); err != nil {
		logger.Warn("tenant reconcile: unfinished creates left to the next pass", slog.Any("error", err))
	}
}
