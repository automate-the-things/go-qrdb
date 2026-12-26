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

package cluster_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// slowStore answers PutMember only after its first `slow` calls, each of
// which waits out the attempt's context and fails with its error the way a
// read on a loaded host does: wrapped by the layers it crossed.
type slowStore struct {
	slow  int32
	calls atomic.Int32
}

func (s *slowStore) PutMember(ctx context.Context, _ uint64, _ []byte, _ time.Duration) error {
	if s.calls.Add(1) > s.slow {
		return nil
	}
	<-ctx.Done()
	return fmt.Errorf("transport: request embedded failed: service: read failed: pebbledb: read failed: : %w", ctx.Err())
}

func (s *slowStore) DeleteMember(context.Context, uint64) error { return nil }

func (s *slowStore) WatchMembers(context.Context) (<-chan cluster.MemberEvent, error) {
	return make(chan cluster.MemberEvent), nil
}

func (s *slowStore) ListMembers(context.Context) ([]cluster.Member, error) { return nil, nil }

// deadlineAdvertiser builds an Advertiser on store whose registration waits
// under the daemon's settler, service.Settle, with policy.
func deadlineAdvertiser(t *testing.T, store cluster.MembershipStore, policy service.SettlePolicy) *cluster.Advertiser {
	t.Helper()
	settle := func(ctx context.Context, attempt func(context.Context) error) error {
		return service.Settle(ctx, policy, attempt)
	}
	adv, err := cluster.NewAdvertiser(store, cluster.Member{NodeID: 1, Address: "127.0.0.1:7001"},
		cluster.AdvertiseConfig{}, cluster.WithAdvertiseSettler(settle))
	if err != nil {
		t.Fatalf("NewAdvertiser: %v", err)
	}
	return adv
}

// A registration whose attempts run past their own deadline on a loaded
// host, while the boot's context is still live, is retried like an election
// and lands once the store answers (#1904).
func TestAdvertiserRegister_RetriesAttemptDeadline(t *testing.T) {
	store := &slowStore{slow: 3}
	adv := deadlineAdvertiser(t, store, service.SettlePolicy{
		Budget: 10 * time.Second, Attempt: 20 * time.Millisecond, Poll: time.Millisecond,
	})
	if err := adv.Register(context.Background()); err != nil {
		t.Fatalf("Register past %d attempt deadlines = %v, want nil", store.slow, err)
	}
	if got := store.calls.Load(); got != store.slow+1 {
		t.Fatalf("PutMember calls = %d, want %d timed-out attempts and the write", got, store.slow+1)
	}
}

// Attempt deadlines that outlast the settler's budget still fail the
// registration, marked so the cause is plain.
func TestAdvertiserRegister_AttemptDeadlineOutlastsSettler(t *testing.T) {
	store := &slowStore{slow: 1 << 30}
	adv := deadlineAdvertiser(t, store, service.SettlePolicy{
		Budget: 150 * time.Millisecond, Attempt: 20 * time.Millisecond, Poll: time.Millisecond,
	})
	err := adv.Register(context.Background())
	if err == nil || !strings.Contains(err.Error(), "failed to register self") {
		t.Fatalf("Register past the settler's budget = %v, want failed to register self", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Register past the settler's budget = %v, want the deadline as its cause", err)
	}
	if store.calls.Load() < 2 {
		t.Fatalf("PutMember calls = %d, want the attempt deadline retried", store.calls.Load())
	}
}

// The caller's own context expiring is not an attempt deadline: it stands
// after the one attempt it cut short.
func TestAdvertiserRegister_CallerDeadlineStands(t *testing.T) {
	store := &slowStore{slow: 1 << 30}
	adv := deadlineAdvertiser(t, store, service.SettlePolicy{
		Budget: 10 * time.Second, Attempt: 5 * time.Second, Poll: time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := adv.Register(ctx)
	if err == nil || errors.Is(err, cluster.ErrAttemptDeadline) {
		t.Fatalf("Register past the caller's deadline = %v, want it unmarked", err)
	}
	if got := store.calls.Load(); got != 1 {
		t.Fatalf("PutMember calls = %d, want the one attempt the caller's deadline ended", got)
	}
}

// errLateRefusal is a store error that is not a deadline.
var errLateRefusal = errors.New("membership: write refused")

// lateErrStore answers every PutMember only after the attempt's deadline has
// passed, with an error that is not context.DeadlineExceeded.
type lateErrStore struct {
	slowStore
}

func (s *lateErrStore) PutMember(ctx context.Context, _ uint64, _ []byte, _ time.Duration) error {
	s.calls.Add(1)
	<-ctx.Done()
	return errLateRefusal
}

// An error that comes back after the attempt deadline but is not the deadline
// stands as it would before it: unmarked, not retried (#1913).
func TestAdvertiserRegister_LateNonDeadlineErrorStands(t *testing.T) {
	store := &lateErrStore{}
	adv := deadlineAdvertiser(t, store, service.SettlePolicy{
		Budget: 10 * time.Second, Attempt: 20 * time.Millisecond, Poll: time.Millisecond,
	})
	err := adv.Register(context.Background())
	if !errors.Is(err, errLateRefusal) {
		t.Fatalf("Register on a late refusal = %v, want %v", err, errLateRefusal)
	}
	if errors.Is(err, cluster.ErrAttemptDeadline) {
		t.Fatalf("Register on a late refusal = %v, want it unmarked", err)
	}
	if got := store.calls.Load(); got != 1 {
		t.Fatalf("PutMember calls = %d, want the one refused attempt", got)
	}
}
