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

package cluster_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
)

// keepaliveStore holds the first keepalive (the second PutMember) until
// release is closed or its context ends, and forgets its lease when that
// keepalive fails, as the SDK's lease-backed store does: a store that has
// forgotten its lease has nothing to revoke, so its DeleteMember withdraws
// nothing and the record is left to expire with the lease.
type keepaliveStore struct {
	inFlight chan struct{}
	release  chan struct{}

	mu      sync.Mutex
	puts    int
	granted bool
	events  []string
}

func newKeepaliveStore() *keepaliveStore {
	return &keepaliveStore{inFlight: make(chan struct{}), release: make(chan struct{})}
}

func (s *keepaliveStore) record(event string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *keepaliveStore) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

func (s *keepaliveStore) PutMember(ctx context.Context, _ uint64, _ []byte, _ time.Duration) error {
	s.mu.Lock()
	s.puts++
	n := s.puts
	if n == 1 {
		s.granted = true
	}
	s.mu.Unlock()
	if n != 2 {
		return nil
	}
	close(s.inFlight)
	select {
	case <-s.release:
		s.record("keepalive answered")
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		s.granted = false
		s.mu.Unlock()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			s.record("keepalive timed out")
		} else {
			s.record("keepalive cut off")
		}
		return ctx.Err()
	}
}

func (s *keepaliveStore) DeleteMember(context.Context, uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.granted {
		s.events = append(s.events, "no lease to revoke")
		return nil
	}
	s.granted = false
	s.events = append(s.events, "withdrawn")
	return nil
}

func (s *keepaliveStore) WatchMembers(context.Context) (<-chan cluster.MemberEvent, error) {
	return make(chan cluster.MemberEvent), nil
}

func (s *keepaliveStore) ListMembers(context.Context) ([]cluster.Member, error) { return nil, nil }

// startKeepaliveAdvertiser starts an Advertiser on store and waits until its
// first keepalive is in flight.
func startKeepaliveAdvertiser(t *testing.T, store *keepaliveStore) *cluster.Advertiser {
	t.Helper()
	adv, err := cluster.NewAdvertiser(store, cluster.Member{NodeID: 3, Address: "127.0.0.1:7003"},
		cluster.AdvertiseConfig{KeepAliveInterval: 500 * time.Millisecond})
	require.NoError(t, err)
	require.NoError(t, adv.Start(context.Background()))
	select {
	case <-store.inFlight:
	case <-time.After(10 * time.Second):
		t.Fatal("no keepalive went out")
	}
	return adv
}

// A graceful stop that lands while a keepalive is in flight lets that
// keepalive answer and only then withdraws the record (go-qrdb#2365).
// Cutting the keepalive off made the store forget its lease, so the
// withdrawal that followed revoked nothing and peers saw the record only
// when its lease expired.
func TestAdvertiser_CloseLetsAKeepaliveInFlightAnswerBeforeWithdrawing(t *testing.T) {
	store := newKeepaliveStore()
	adv := startKeepaliveAdvertiser(t, store)

	closed := make(chan error, 1)
	go func() { closed <- adv.CloseContext(context.Background()) }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned (%v) before the keepalive in flight answered: %v", err, store.recorded())
	case <-time.After(50 * time.Millisecond):
	}
	close(store.release)
	require.NoError(t, <-closed)
	assert.Equal(t, []string{"keepalive answered", "withdrawn"}, store.recorded())
}

// The wait for a keepalive in flight is bounded by the close's context: a
// keepalive that never answers is cut off when that context ends, not left
// to run out its own interval.
func TestAdvertiser_CloseContextBoundsTheWaitForAKeepaliveInFlight(t *testing.T) {
	store := newKeepaliveStore()
	adv := startKeepaliveAdvertiser(t, store)

	ctx, cancel := context.WithCancel(context.Background())
	closed := make(chan error, 1)
	go func() { closed <- adv.CloseContext(ctx) }()
	cancel()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("CloseContext did not return after its context ended")
	}
	events := store.recorded()
	require.NotEmpty(t, events)
	assert.Equal(t, "keepalive cut off", events[0], "the keepalive ran out its own deadline: %v", events)
}
