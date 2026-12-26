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

package bootstrap

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// claimHeldUsers holds the first CreateUser after it has claimed the
// username and before the account is written -- the window kvUserStore's
// claim-then-put create has -- until release is closed. Every other create
// of the name meanwhile finds it claimed, as the real store answers.
type claimHeldUsers struct {
	user.UserServicer
	once    sync.Once
	held    chan struct{}
	release chan struct{}
}

func (u *claimHeldUsers) CreateUser(ctx context.Context, req *user.CreateUserRequest) (*user.User, error) {
	first := false
	u.once.Do(func() { first = true })
	if !first {
		return nil, &user.UsernameExistsError{Username: req.Username, TenantID: req.TenantID}
	}
	close(u.held)
	<-u.release
	return u.UserServicer.CreateUser(ctx, req)
}

type completionResult struct {
	done bool
	err  error
}

// TestCompletePendingTenantAdmin_WaitsForTheCompletionInFlight is
// go-qrdb#2425: tenant onboarding's own completion has claimed the admin's
// username but not yet written the account when the admin's first request
// runs the middleware's completion of the same record. That second attempt
// must wait for the first instead of failing on the half-written account --
// its caller reads the account right after it, and before the fix read one
// with no binding. Once the first is released, the second finds the record
// consumed and the account bound.
func TestCompletePendingTenantAdmin_WaitsForTheCompletionInFlight(t *testing.T) {
	r := newReplicatedIdentity(t)
	users := &claimHeldUsers{UserServicer: r.users, held: make(chan struct{}), release: make(chan struct{})}
	deps := r.node(r.pending, always(true))
	deps.Users = users

	waiting := make(chan string, 1)
	onCompletionWait = func(tenantID string) { waiting <- tenantID }
	t.Cleanup(func() { onCompletionWait = nil })

	first := make(chan completionResult, 1)
	go func() {
		done, err := CompletePendingTenantAdmin(context.Background(), "acme", deps)
		first <- completionResult{done, err}
	}()
	<-users.held

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	second := make(chan completionResult, 1)
	go func() {
		done, err := CompletePendingTenantAdmin(ctx, "acme", deps)
		second <- completionResult{done, err}
	}()

	select {
	case tenantID := <-waiting:
		if tenantID != "acme" {
			t.Fatalf("the second attempt waited for tenant %q, want acme", tenantID)
		}
	case res := <-second:
		close(users.release)
		<-first
		t.Fatalf("the second attempt returned (%v, %v) while the first held the account half-written; admin then %+v",
			res.done, res.err, r.admin(t))
	}

	close(users.release)
	if res := <-first; res.err != nil || !res.done {
		t.Fatalf("first attempt = %v, %v; want true, nil", res.done, res.err)
	}
	res := <-second
	if res.err != nil || res.done {
		t.Fatalf("second attempt = %v, %v; want false, nil (the record consumed by the first)", res.done, res.err)
	}
	if admin := r.admin(t); admin == nil || len(admin.CertBindings) != 1 || r.stillPending(t) {
		t.Fatalf("after both: admin %+v, pending %v; want one bound account, no record", admin, r.stillPending(t))
	}
}

// TestCompletePendingTenantAdmin_WaitEndsWithTheContext: an attempt waiting
// for another on the same record gives up when its own context ends, and
// writes nothing.
func TestCompletePendingTenantAdmin_WaitEndsWithTheContext(t *testing.T) {
	r := newReplicatedIdentity(t)
	key, ok := completionKey("acme", r.node(r.pending, always(true)))
	if !ok {
		t.Fatal("a pending store pointer names no lock")
	}
	release, err := completions.acquire(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	onCompletionWait = func(string) { cancel() }
	t.Cleanup(func() { onCompletionWait = nil })

	done, err := CompletePendingTenantAdmin(ctx, "acme", r.node(r.pending, always(true)))
	if done || !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting attempt = %v, %v; want false, context.Canceled", done, err)
	}
	if r.admin(t) != nil || !r.stillPending(t) {
		t.Fatal("the attempt that gave up wrote: an account exists or the record is gone")
	}
}

// TestCompletionKey_OnePerRecord: the lock is the record's -- one tenant in
// one store -- and a store that cannot name one leaves the attempt unordered.
func TestCompletionKey_OnePerRecord(t *testing.T) {
	a := tenantadmin.NewKVStore(nil)
	b := tenantadmin.NewKVStore(nil)
	ka, _ := completionKey("acme", Dependencies{PendingAdmins: a})
	if kb, _ := completionKey("acme", Dependencies{PendingAdmins: b}); ka == kb {
		t.Fatal("two stores share a lock")
	}
	if kt, _ := completionKey("other", Dependencies{PendingAdmins: a}); ka == kt {
		t.Fatal("two tenants share a lock")
	}
	if ks, ok := completionKey("acme", Dependencies{PendingSOs: a}); !ok || ks != ka {
		t.Fatal("an SO-only completion does not take its store's lock")
	}
	if _, ok := completionKey("acme", Dependencies{}); ok {
		t.Fatal("no store named a lock")
	}
	if _, ok := completionKey("acme", Dependencies{PendingAdmins: uncomparableStore{}}); ok {
		t.Fatal("a store that is not comparable named a lock")
	}
	release, err := completions.acquire(context.Background(), ka)
	if err != nil {
		t.Fatal(err)
	}
	release()
	completions.mu.Lock()
	_, left := completions.held[ka]
	completions.mu.Unlock()
	if left {
		t.Fatal("a released lock outlived its last holder")
	}
}

// uncomparableStore is a tenantadmin.Store whose value cannot be a map key.
type uncomparableStore struct {
	tenantadmin.Store
	_ []byte
}
