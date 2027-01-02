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

package user

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// The audit action the docs promise, as a literal.
func TestAuditActionPendingReaped_IsTheDocumentedAction(t *testing.T) {
	if AuditActionPendingReaped != "pending_reaped" {
		t.Fatalf("AuditActionPendingReaped = %q, want %q", AuditActionPendingReaped, "pending_reaped")
	}
}

// crashKV stops the process -- a panic the test recovers, so no deferred
// compensation sees an error to undo -- right after a Delete of a key with
// the crashAfter prefix has landed.
type crashKV struct {
	*memKVStore
	crashAfter string
}

type crashed struct{}

func (s *crashKV) Delete(ctx context.Context, key string) error {
	if err := s.memKVStore.Delete(ctx, key); err != nil {
		return err
	}
	if s.crashAfter != "" && strings.HasPrefix(key, s.crashAfter) {
		s.crashAfter = ""
		panic(crashed{})
	}
	return nil
}

// sweepUntilCrash runs one sweep and reports whether it was stopped by the
// injected crash.
func sweepUntilCrash(t *testing.T, r *PendingReaper, tenantID string) (stopped bool) {
	t.Helper()
	defer func() {
		if v := recover(); v != nil {
			if _, ok := v.(crashed); !ok {
				panic(v)
			}
			stopped = true
		}
	}()
	_, _ = r.Sweep(context.Background(), tenantID)
	return false
}

func countAudits(al *fakeAuditLogger, action string) int {
	n := 0
	for _, ev := range al.snapshot() {
		if ev.Action == action {
			n++
		}
	}
	return n
}

// A reap that stops right after the delete removed the tenant index leaves
// an account ListUsers no longer returns. The reap marker the claim wrote
// still names it, so the next sweep finishes the delete and audits it.
func TestPendingReaper_ResumesDeleteInterruptedAfterTenantIndex(t *testing.T) {
	kv := &crashKV{memKVStore: newMemKVStore()}
	al := &fakeAuditLogger{}
	svc, err := NewStore(kv, newTestIDGen(t), WithAuditLogger(al))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	clock := &fakeClock{now: time.Now().UTC().Add(time.Hour)}
	u := createPending(t, svc, "halted", "acme", time.Minute)
	factors := &fakeFactors{byUser: map[uint64][]*auth.AuthFactor{u.ID: {{ID: "f-h", UserID: u.ID}}}}
	r, err := NewPendingReaper(PendingReaperConfig{Users: svc, Factors: factors, Now: clock.Now})
	if err != nil {
		t.Fatalf("NewPendingReaper: %v", err)
	}

	kv.crashAfter = keyPrefixTenant
	if !sweepUntilCrash(t, r, "acme") {
		t.Fatal("the sweep never reached the tenant index delete")
	}
	resp, err := svc.ListUsers(ctx, &ListUsersRequest{TenantID: "acme"})
	if err != nil || len(resp.Users) != 0 {
		t.Fatalf("ListUsers after the crash = %v, %v; want the account unlisted", resp, err)
	}
	if _, err := svc.GetUser(ctx, u.ID); err != nil {
		t.Fatalf("primary record gone before the crash point: %v", err)
	}
	if ids, err := svc.(PendingExpirer).ListExpiryClaims(ctx, "acme"); err != nil || len(ids) != 1 || ids[0] != u.ID {
		t.Fatalf("ListExpiryClaims = %v, %v; want [%d]", ids, err, u.ID)
	}

	n, err := r.Sweep(ctx, "acme")
	if err != nil || n != 1 {
		t.Fatalf("resuming sweep = %d, %v; want 1, nil", n, err)
	}
	var nf *UserNotFoundError
	if _, err := svc.GetUser(ctx, u.ID); !errors.As(err, &nf) {
		t.Fatalf("account survived the resuming sweep: %v", err)
	}
	if got := countAudits(al, "pending_reaped"); got != 1 {
		t.Fatalf("pending_reaped audits = %d, want 1", got)
	}
	if ids, err := svc.(PendingExpirer).ListExpiryClaims(ctx, "acme"); err != nil || len(ids) != 0 {
		t.Fatalf("reap marker left after the delete finished: %v, %v", ids, err)
	}
	if n, err := r.Sweep(ctx, "acme"); err != nil || n != 0 {
		t.Fatalf("sweep after the finish = %d, %v; want 0, nil", n, err)
	}
}

// A reap that stops right after the primary record is deleted leaves only the
// marker; the next sweep audits the reap and drops the marker.
func TestPendingReaper_ResumesDeleteInterruptedAfterPrimary(t *testing.T) {
	kv := &crashOnPrimaryKV{memKVStore: newMemKVStore()}
	al := &fakeAuditLogger{}
	svc, err := NewStore(kv, newTestIDGen(t), WithAuditLogger(al))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	clock := &fakeClock{now: time.Now().UTC().Add(time.Hour)}
	u := createPending(t, svc, "halfway", "acme", time.Minute)
	r, err := NewPendingReaper(PendingReaperConfig{Users: svc, Now: clock.Now})
	if err != nil {
		t.Fatalf("NewPendingReaper: %v", err)
	}

	kv.primary = primaryKey(u.ID)
	if !sweepUntilCrash(t, r, "acme") {
		t.Fatal("the sweep never reached the primary delete")
	}
	if _, err := svc.GetUser(ctx, u.ID); err == nil {
		t.Fatal("primary record survived the crash point")
	}
	if ids, err := svc.(PendingExpirer).ListExpiryClaims(ctx, "acme"); err != nil || len(ids) != 1 || ids[0] != u.ID {
		t.Fatalf("ListExpiryClaims after the crash = %v, %v; want [%d]", ids, err, u.ID)
	}
	if got := countAudits(al, "pending_reaped"); got != 0 {
		t.Fatalf("pending_reaped audited before the reap finished: %d", got)
	}

	n, err := r.Sweep(ctx, "acme")
	if err != nil || n != 1 {
		t.Fatalf("resuming sweep = %d, %v; want 1, nil", n, err)
	}
	if got := countAudits(al, "pending_reaped"); got != 1 {
		t.Fatalf("pending_reaped audits = %d, want 1", got)
	}
	if ids, err := svc.(PendingExpirer).ListExpiryClaims(ctx, "acme"); err != nil || len(ids) != 0 {
		t.Fatalf("reap marker left after the delete finished: %v, %v", ids, err)
	}
}

// crashOnPrimaryKV crashes right after the conditional delete of primary
// lands, before anything after it -- the audit and the marker's removal --
// runs.
type crashOnPrimaryKV struct {
	*memKVStore
	primary string
}

func (s *crashOnPrimaryKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	ok, err := s.memKVStore.CompareAndDelete(ctx, key, expected)
	if err == nil && ok && s.primary != "" && key == s.primary {
		s.primary = ""
		panic(crashed{})
	}
	return ok, err
}

// An earlier sweep judges the account not yet expired and pauses before it
// drops the reap marker. A later sweep claims the account, deletes the
// primary and fails to remove its marker, so the marker is the only recovery
// record. The earlier sweep must leave that marker in place, and the next
// sweep must finish the reap from it.
func TestClaimExpiredPending_EarlierSweepKeepsMarkerOfUnfinishedDelete(t *testing.T) {
	ctx := context.Background()
	kv := &lcfaultKV{memKVStore: newMemKVStore(), prefix: keyPrefixReap}
	svc, err := NewStore(kv, newTestIDGen(t))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	exp := svc.(PendingExpirer)
	u := createPending(t, svc, "paused", "acme", time.Hour)
	early := time.Now().UTC()
	late := early.Add(2 * time.Hour)

	var lateErr, deleteErr error
	kv.beforeGet = func() {
		if _, lateErr = exp.ClaimExpiredPending(ctx, u.ID, late); lateErr != nil {
			return
		}
		kv.deleteErr = errors.New("marker delete failed")
		_, deleteErr = exp.DeleteExpiredPending(ctx, u.ID, late)
		kv.deleteErr = nil
	}

	var notPending *AccountNotPendingError
	if _, err := exp.ClaimExpiredPending(ctx, u.ID, early); !errors.As(err, &notPending) {
		t.Fatalf("early sweep = %v, want AccountNotPendingError", err)
	}
	if lateErr != nil || deleteErr == nil {
		t.Fatalf("late sweep claim = %v, delete = %v; want a claim and an unfinished reap", lateErr, deleteErr)
	}
	if _, err := svc.GetUser(ctx, u.ID); err == nil {
		t.Fatal("primary record survived the late sweep's delete")
	}
	if ids, err := exp.ListExpiryClaims(ctx, "acme"); err != nil || len(ids) != 1 || ids[0] != u.ID {
		t.Fatalf("ListExpiryClaims after the overlap = %v, %v; want [%d]", ids, err, u.ID)
	}

	if _, err := exp.DeleteExpiredPending(ctx, u.ID, late); err != nil {
		t.Fatalf("next sweep's reap: %v", err)
	}
	if ids, err := exp.ListExpiryClaims(ctx, "acme"); err != nil || len(ids) != 0 {
		t.Fatalf("reap marker left after the reap finished: %v, %v", ids, err)
	}
}

// A marker an overlapping claim writes between the earlier sweep's marker
// read and its delete survives: the stale-marker delete compares against the
// bytes the earlier sweep read.
func TestClaimExpiredPending_StaleDropComparesTheMarkerRead(t *testing.T) {
	ctx := context.Background()
	kv, exp, svc := lcnewFaultStore(t)
	u := createPending(t, svc, "window", "acme", time.Hour)
	early := time.Now().UTC()
	late := early.Add(2 * time.Hour)

	kv.prefix = keyPrefixReap
	var lateErr error
	kv.afterGet = func() { _, lateErr = exp.ClaimExpiredPending(ctx, u.ID, late) }

	var notPending *AccountNotPendingError
	if _, err := exp.ClaimExpiredPending(ctx, u.ID, early); !errors.As(err, &notPending) {
		t.Fatalf("early sweep = %v, want AccountNotPendingError", err)
	}
	if lateErr != nil {
		t.Fatalf("late sweep: %v", lateErr)
	}
	if ids, err := exp.ListExpiryClaims(ctx, "acme"); err != nil || len(ids) != 1 || ids[0] != u.ID {
		t.Fatalf("ListExpiryClaims after the overlap = %v, %v; want [%d]", ids, err, u.ID)
	}
}

// A marker an interrupted claim left on an account that was then activated
// is dropped by the next claim, which refuses the account.
func TestClaimExpiredPending_DropsStaleMarkerOfActivatedAccount(t *testing.T) {
	svc := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC().Add(time.Hour)
	u := createPending(t, svc, "revived", "acme", time.Minute)
	s := svc.(*kvUserStore)
	if _, err := s.putReapMarker(ctx, u); err != nil {
		t.Fatalf("putReapMarker: %v", err)
	}
	if err := svc.EnableUser(ctx, u.ID); err != nil {
		t.Fatalf("EnableUser: %v", err)
	}
	var notPending *AccountNotPendingError
	if _, err := s.ClaimExpiredPending(ctx, u.ID, now); !errors.As(err, &notPending) {
		t.Fatalf("claim of an activated account = %v, want AccountNotPendingError", err)
	}
	if ids, err := s.ListExpiryClaims(ctx, "acme"); err != nil || len(ids) != 0 {
		t.Fatalf("stale marker kept: %v, %v", ids, err)
	}
}
