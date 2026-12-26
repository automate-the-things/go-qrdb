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
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// racingKVStore runs hook once, right after the first Get of watchKey
// returns, so a commit lands between ActivatePending's read and its write.
type racingKVStore struct {
	*memKVStore
	watchKey string
	fired    atomic.Bool
	hook     func()
}

func (r *racingKVStore) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := r.memKVStore.Get(ctx, key)
	if key == r.watchKey && r.hook != nil && r.fired.CompareAndSwap(false, true) {
		r.hook()
	}
	return v, err
}

func TestActivatePending_ActivatesAPendingAccount(t *testing.T) {
	s := newActivationStore(t)
	ctx := context.Background()
	u, err := s.CreateUser(ctx, &CreateUserRequest{Username: "invitee", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	got, err := s.ActivatePending(ctx, u.ID)
	if err != nil {
		t.Fatalf("ActivatePending: %v", err)
	}
	if got.Lifecycle != LifecycleActive {
		t.Fatalf("returned lifecycle = %s, want active", got.Lifecycle)
	}
	stored, _ := s.GetUser(ctx, u.ID)
	if stored.Lifecycle != LifecycleActive {
		t.Fatalf("stored lifecycle = %s, want active", stored.Lifecycle)
	}
}

func TestActivatePending_RefusesAnAccountThatIsNotPending(t *testing.T) {
	s := newActivationStore(t)
	ctx := context.Background()
	active, _ := s.CreateUser(ctx, &CreateUserRequest{Username: "active", TenantID: "acme", WithoutEmailLoginKey: true})
	disabled, _ := s.CreateUser(ctx, &CreateUserRequest{Username: "off", TenantID: "acme", WithoutEmailLoginKey: true, Lifecycle: LifecycleDisabled})
	deleting, _ := s.CreateUser(ctx, &CreateUserRequest{Username: "gone", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})
	deleting.Lifecycle = LifecycleDeleting
	raw, err := json.Marshal(deleting)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := s.store.Put(ctx, primaryKey(deleting.ID), raw); err != nil {
		t.Fatalf("put deleting record: %v", err)
	}

	for _, u := range []*User{active, disabled, deleting} {
		before, _ := s.store.Get(ctx, primaryKey(u.ID))
		_, err := s.ActivatePending(ctx, u.ID)
		var np *AccountNotPendingError
		if !errors.As(err, &np) || np.ID != u.ID || np.Lifecycle != string(u.Lifecycle) {
			t.Fatalf("%s: err = %v, want *AccountNotPendingError for %s", u.Username, err, u.Lifecycle)
		}
		after, _ := s.store.Get(ctx, primaryKey(u.ID))
		if string(before) != string(after) {
			t.Fatalf("%s: a refused activation wrote the record", u.Username)
		}
	}
}

func TestActivatePending_RefusesADisableCommittedBetweenReadAndWrite(t *testing.T) {
	mem := newMemKVStore()
	racing := &racingKVStore{memKVStore: mem}
	s := &kvUserStore{store: racing, idgen: newTestIDGen(t)}
	ctx := context.Background()
	u, err := s.CreateUser(ctx, &CreateUserRequest{Username: "invitee", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	racing.watchKey = primaryKey(u.ID)
	racing.hook = func() {
		if derr := s.DisableUser(ctx, u.ID); derr != nil {
			t.Errorf("DisableUser: %v", derr)
		}
	}

	_, err = s.ActivatePending(ctx, u.ID)
	var np *AccountNotPendingError
	if !errors.As(err, &np) || np.Lifecycle != string(LifecycleDisabled) {
		t.Fatalf("err = %v, want *AccountNotPendingError for disabled", err)
	}
	if !racing.fired.Load() {
		t.Fatal("the racing disable never ran")
	}
	stored, _ := s.GetUser(ctx, u.ID)
	if stored.Lifecycle != LifecycleDisabled {
		t.Fatalf("stored lifecycle = %s, want disabled", stored.Lifecycle)
	}
}

// everyReadKVStore runs hook(n) after the n-th read (1-based) of watchKey made
// by the code under test. Reads the hook itself makes are not counted, so a
// hook that commits through the store sees the record without re-firing. The
// hook runs after the read returns and before the caller's CAS, so whatever
// it commits wins that CAS deterministically.
type everyReadKVStore struct {
	*memKVStore
	watchKey string
	reads    int
	inHook   bool
	hook     func(n int)
}

func (r *everyReadKVStore) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := r.memKVStore.Get(ctx, key)
	if key == r.watchKey && !r.inHook && r.hook != nil {
		r.reads++
		r.inHook = true
		r.hook(r.reads)
		r.inHook = false
	}
	return v, err
}

// loseEveryActivationCAS builds a store whose every ActivatePending attempt
// loses its CAS: each attempt's read is followed by a write that keeps the
// account pending (a rename), except the read of the final attempt, which is
// followed by last. It returns the store and the pending user.
func loseEveryActivationCAS(t *testing.T, last func(s *kvUserStore, id uint64) error) (*kvUserStore, *everyReadKVStore, *User) {
	t.Helper()
	wrapped := &everyReadKVStore{memKVStore: newMemKVStore()}
	s := &kvUserStore{store: wrapped, idgen: newTestIDGen(t)}
	ctx := context.Background()
	u, err := s.CreateUser(ctx, &CreateUserRequest{Username: "invitee", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	names := []string{"Rename One", "Rename Two", "Rename Three"}
	wrapped.watchKey = primaryKey(u.ID)
	wrapped.hook = func(n int) {
		switch {
		case n < certBindingMutationAttempts:
			if _, uerr := s.UpdateUser(ctx, &UpdateUserRequest{ID: u.ID, Name: names[n-1]}); uerr != nil {
				t.Errorf("rename before attempt %d's CAS: %v", n, uerr)
			}
		case n == certBindingMutationAttempts:
			if lerr := last(s, u.ID); lerr != nil {
				t.Errorf("write before the final CAS: %v", lerr)
			}
		}
	}
	return s, wrapped, u
}

func TestActivatePending_TransitionWinningTheFinalCASRefusesAsNotPending(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		last func(s *kvUserStore, id uint64) error
		want Lifecycle
	}{
		{
			name: "disable",
			last: func(s *kvUserStore, id uint64) error { return s.DisableUser(ctx, id) },
			want: LifecycleDisabled,
		},
		{
			name: "begin delete",
			last: func(s *kvUserStore, id uint64) error {
				_, err := s.UpdateUser(ctx, &UpdateUserRequest{ID: id, Lifecycle: LifecycleDeleting})
				return err
			},
			want: LifecycleDeleting,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, wrapped, u := loseEveryActivationCAS(t, tc.last)

			_, err := s.ActivatePending(ctx, u.ID)
			var np *AccountNotPendingError
			if !errors.As(err, &np) {
				t.Fatalf("err = %v, want *AccountNotPendingError", err)
			}
			if np.ID != u.ID || np.Lifecycle != string(tc.want) {
				t.Fatalf("refusal = %+v, want id %d lifecycle %s", np, u.ID, tc.want)
			}
			var lost *ConcurrentUpdateError
			if errors.As(err, &lost) {
				t.Fatalf("err = %v also reads as ConcurrentUpdateError", err)
			}
			if wrapped.reads < certBindingMutationAttempts {
				t.Fatalf("only %d attempts read the record; the final CAS was never raced", wrapped.reads)
			}
			stored, gerr := s.GetUser(ctx, u.ID)
			if gerr != nil {
				t.Fatalf("GetUser: %v", gerr)
			}
			if stored.Lifecycle != tc.want {
				t.Fatalf("stored lifecycle = %s, want %s (no activation)", stored.Lifecycle, tc.want)
			}
		})
	}
}

func TestActivatePending_DeleteWinningTheFinalCASRefusesAsNotFound(t *testing.T) {
	ctx := context.Background()
	s, _, u := loseEveryActivationCAS(t, func(s *kvUserStore, id uint64) error { return s.DeleteUser(ctx, id) })

	_, err := s.ActivatePending(ctx, u.ID)
	var nf *UserNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("err = %v, want *UserNotFoundError", err)
	}
	var lost *ConcurrentUpdateError
	if errors.As(err, &lost) {
		t.Fatalf("err = %v also reads as ConcurrentUpdateError", err)
	}
}

func TestActivatePending_StillPendingAfterTheBoundReportsTheConflict(t *testing.T) {
	ctx := context.Background()
	s, _, u := loseEveryActivationCAS(t, func(s *kvUserStore, id uint64) error {
		_, err := s.UpdateUser(ctx, &UpdateUserRequest{ID: id, Name: "Rename Last"})
		return err
	})

	_, err := s.ActivatePending(ctx, u.ID)
	var lost *ConcurrentUpdateError
	if !errors.As(err, &lost) {
		t.Fatalf("err = %v, want *ConcurrentUpdateError", err)
	}
	stored, gerr := s.GetUser(ctx, u.ID)
	if gerr != nil {
		t.Fatalf("GetUser: %v", gerr)
	}
	if stored.Lifecycle != LifecyclePending {
		t.Fatalf("stored lifecycle = %s, want pending (no activation)", stored.Lifecycle)
	}
}

func TestActivatePending_ConcurrentCallsHaveOneWinner(t *testing.T) {
	s := newActivationStore(t)
	ctx := context.Background()
	u, _ := s.CreateUser(ctx, &CreateUserRequest{Username: "invitee", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})

	const racers = 8
	errs := make([]error, racers)
	var wg sync.WaitGroup
	for i := range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = s.ActivatePending(ctx, u.ID)
		}()
	}
	wg.Wait()

	winners := 0
	for i, err := range errs {
		if err == nil {
			winners++
			continue
		}
		var np *AccountNotPendingError
		var lost *ConcurrentUpdateError
		if !errors.As(err, &np) && !errors.As(err, &lost) {
			t.Fatalf("racer %d: %v", i, err)
		}
	}
	if winners != 1 {
		t.Fatalf("%d activations committed, want exactly 1", winners)
	}
	stored, _ := s.GetUser(ctx, u.ID)
	if stored.Lifecycle != LifecycleActive {
		t.Fatalf("stored lifecycle = %s, want active", stored.Lifecycle)
	}
}

func TestActivatePending_RejectsZeroIDAndMissingUser(t *testing.T) {
	s := newActivationStore(t)
	ctx := context.Background()
	var ve *ValidationError
	if _, err := s.ActivatePending(ctx, 0); !errors.As(err, &ve) {
		t.Fatalf("zero id: err = %v, want *ValidationError", err)
	}
	var nf *UserNotFoundError
	if _, err := s.ActivatePending(ctx, 424242); !errors.As(err, &nf) {
		t.Fatalf("missing user: err = %v, want *UserNotFoundError", err)
	}
}

// loseEveryMemActivationCAS makes every one of ActivatePending's conditional
// commits on u's primary record lose: right before each of them, it commits
// a competing write through the real store. Writes the hook itself makes are
// not interfered with. compete is called with the attempt number, starting
// at 1. It returns the number of activation commits it interfered with.
func loseEveryMemActivationCAS(t *testing.T, kv *memKVStore, s *kvUserStore, id uint64, compete func(attempt int) error) *int {
	t.Helper()
	key := primaryKey(id)
	attempts := 0
	inHook := false
	kv.beforeCAS = func(k string) {
		if k != key || inHook {
			return
		}
		inHook = true
		defer func() { inHook = false }()
		attempts++
		if err := compete(attempts); err != nil {
			t.Errorf("competing write %d: %v", attempts, err)
		}
	}
	t.Cleanup(func() { kv.beforeCAS = nil })
	return &attempts
}

func TestActivatePending_LastLostCommitToADisableIsNotPending(t *testing.T) {
	kv := newMemKVStore()
	s := &kvUserStore{store: kv, idgen: newTestIDGen(t)}
	ctx := context.Background()
	u, err := s.CreateUser(ctx, &CreateUserRequest{Username: "invitee", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	attempts := loseEveryMemActivationCAS(t, kv, s, u.ID, func(attempt int) error {
		if attempt < certBindingMutationAttempts {
			_, err := s.UpdateUser(ctx, &UpdateUserRequest{ID: u.ID, Name: fmt.Sprintf("invitee %d", attempt)})
			return err
		}
		return s.DisableUser(ctx, u.ID)
	})

	_, err = s.ActivatePending(ctx, u.ID)
	var np *AccountNotPendingError
	if !errors.As(err, &np) || np.ID != u.ID || np.Lifecycle != string(LifecycleDisabled) {
		t.Fatalf("err = %v, want *AccountNotPendingError for disabled", err)
	}
	if *attempts != certBindingMutationAttempts {
		t.Fatalf("interfered with %d commits, want %d", *attempts, certBindingMutationAttempts)
	}
	stored, _ := s.GetUser(ctx, u.ID)
	if stored.Lifecycle != LifecycleDisabled {
		t.Fatalf("stored lifecycle = %s, want disabled", stored.Lifecycle)
	}
}

func TestActivatePending_LastLostCommitToAnActivationIsNotPending(t *testing.T) {
	kv := newMemKVStore()
	s := &kvUserStore{store: kv, idgen: newTestIDGen(t)}
	ctx := context.Background()
	u, err := s.CreateUser(ctx, &CreateUserRequest{Username: "invitee", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	loseEveryMemActivationCAS(t, kv, s, u.ID, func(attempt int) error {
		if attempt < certBindingMutationAttempts {
			_, err := s.UpdateUser(ctx, &UpdateUserRequest{ID: u.ID, Name: fmt.Sprintf("invitee %d", attempt)})
			return err
		}
		_, err := s.ActivatePending(ctx, u.ID)
		return err
	})

	_, err = s.ActivatePending(ctx, u.ID)
	var np *AccountNotPendingError
	if !errors.As(err, &np) || np.ID != u.ID || np.Lifecycle != string(LifecycleActive) {
		t.Fatalf("err = %v, want *AccountNotPendingError for active", err)
	}
	stored, _ := s.GetUser(ctx, u.ID)
	if stored.Lifecycle != LifecycleActive {
		t.Fatalf("stored lifecycle = %s, want active", stored.Lifecycle)
	}
}

func TestActivatePending_EveryCommitLostWhileStillPendingIsAConflict(t *testing.T) {
	kv := newMemKVStore()
	s := &kvUserStore{store: kv, idgen: newTestIDGen(t)}
	ctx := context.Background()
	u, err := s.CreateUser(ctx, &CreateUserRequest{Username: "invitee", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	loseEveryMemActivationCAS(t, kv, s, u.ID, func(attempt int) error {
		_, err := s.UpdateUser(ctx, &UpdateUserRequest{ID: u.ID, Name: fmt.Sprintf("invitee %d", attempt)})
		return err
	})

	_, err = s.ActivatePending(ctx, u.ID)
	var lost *ConcurrentUpdateError
	if !errors.As(err, &lost) || lost.ID != u.ID {
		t.Fatalf("err = %v, want *ConcurrentUpdateError", err)
	}
	stored, _ := s.GetUser(ctx, u.ID)
	if stored.Lifecycle != LifecyclePending {
		t.Fatalf("stored lifecycle = %s, want pending", stored.Lifecycle)
	}
}
