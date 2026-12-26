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

package main

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
)

// consumeTestNotFoundError is the not-found shape firstboot's record readers
// recognise (a KeyNotFound method).
type consumeTestNotFoundError struct{ key string }

func (e *consumeTestNotFoundError) Error() string       { return "not found: " + e.key }
func (e *consumeTestNotFoundError) KeyNotFound() string { return e.key }

// consumeTestStore is a map-backed firstboot.PendingAdminCertStore whose
// Put can be made to fail.
type consumeTestStore struct {
	records map[string][]byte
	puts    int
	putErr  error
}

func newConsumeTestStore() *consumeTestStore {
	return &consumeTestStore{records: map[string][]byte{}}
}

func (s *consumeTestStore) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	if _, ok := s.records[key]; ok {
		return false, nil
	}
	s.records[key] = value
	return true, nil
}

func (s *consumeTestStore) Get(_ context.Context, key string) ([]byte, error) {
	v, ok := s.records[key]
	if !ok {
		return nil, &consumeTestNotFoundError{key: key}
	}
	return v, nil
}

func (s *consumeTestStore) Put(_ context.Context, key string, value []byte) error {
	s.puts++
	if s.putErr != nil {
		return s.putErr
	}
	s.records[key] = value
	return nil
}

func (s *consumeTestStore) Delete(_ context.Context, key string) error {
	delete(s.records, key)
	return nil
}

// TestConsumePendingSystemSOAfterFirstBoot (PR #1579 review round 2, P1):
// the node whose first boot ran with the pending system SO record consumes
// it before serving, so a later deletion of the SO cannot leave the record
// pending for the next start to re-create the account from; a failed
// consumption fails the boot.
func TestConsumePendingSystemSOAfterFirstBoot(t *testing.T) {
	ctx := context.Background()

	t.Run("no pending SO writes nothing", func(t *testing.T) {
		store := newConsumeTestStore()
		if err := consumePendingSystemSOAfterFirstBoot(ctx, store, nil); err != nil {
			t.Fatalf("consume with no pending SO = %v, want nil", err)
		}
		if store.puts != 0 || len(store.records) != 0 {
			t.Fatalf("consume with no pending SO wrote %d records (%d puts)", len(store.records), store.puts)
		}
	})

	t.Run("a pending record becomes consumed", func(t *testing.T) {
		store := newConsumeTestStore()
		store.records[firstboot.PendingSystemSOKey] = []byte(`{"username":"secofficer"}`)
		if err := consumePendingSystemSOAfterFirstBoot(ctx, store, &firstboot.SOConfig{Username: "secofficer"}); err != nil {
			t.Fatalf("consume = %v, want nil", err)
		}
		if !firstboot.SystemSOConsumed(ctx, store) {
			t.Fatal("the pending system SO record is still pending after first boot ran with it")
		}
	})

	// The handoff is consumed only for the exact SO this first boot
	// enrolled (firstboot.ConsumeEnrolledSystemSO, as the embedded node
	// does): a record naming another SO stays pending for the next start.
	t.Run("a different pending SO stays pending", func(t *testing.T) {
		store := newConsumeTestStore()
		store.records[firstboot.PendingSystemSOKey] = []byte(`{"username":"otherofficer"}`)
		if err := consumePendingSystemSOAfterFirstBoot(ctx, store, &firstboot.SOConfig{Username: "secofficer"}); err != nil {
			t.Fatalf("consume = %v, want nil", err)
		}
		if firstboot.SystemSOConsumed(ctx, store) {
			t.Fatal("first boot consumed a pending system SO record it did not enrol")
		}
		if store.puts != 0 {
			t.Fatalf("consume of another SO's record wrote %d times, want 0", store.puts)
		}
	})

	t.Run("a failed read fails the boot", func(t *testing.T) {
		store := newConsumeTestStore()
		store.records[firstboot.PendingSystemSOKey] = []byte(`{not json`)
		err := consumePendingSystemSOAfterFirstBoot(ctx, store, &firstboot.SOConfig{Username: "secofficer"})
		var bootErr *AuthBootstrapError
		if !errors.As(err, &bootErr) {
			t.Fatalf("consume with an unreadable record = %v (%T), want *AuthBootstrapError", err, err)
		}
		if store.puts != 0 {
			t.Fatalf("consume of an unreadable record wrote %d times, want 0", store.puts)
		}
	})

	t.Run("a failed write fails the boot", func(t *testing.T) {
		store := newConsumeTestStore()
		store.records[firstboot.PendingSystemSOKey] = []byte(`{"username":"secofficer"}`)
		store.putErr = errors.New("store unavailable")
		err := consumePendingSystemSOAfterFirstBoot(ctx, store, &firstboot.SOConfig{Username: "secofficer"})
		var bootErr *AuthBootstrapError
		if !errors.As(err, &bootErr) {
			t.Fatalf("consume with a failing store = %v (%T), want *AuthBootstrapError", err, err)
		}
		if firstboot.SystemSOConsumed(ctx, store) {
			t.Fatal("a failed write reports the record consumed")
		}
	})
}
