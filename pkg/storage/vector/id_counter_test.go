// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package vector

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector/schema"
)

// overtakeWindow bounds how long a test lets a second operation try to
// overtake a counter store that is held in flight. A correct store never lets
// it, so the window only runs out when the code is right.
const overtakeWindow = 200 * time.Millisecond

// openCounterStore opens the store in dir.
func openCounterStore(t *testing.T, dir string) *PebbleVectorStorage {
	t.Helper()
	s, err := NewPebbleVectorStorage(DefaultConfig(dir), &testLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// requireNoStoredCounter fails unless namespace has no ID sequence key.
func requireNoStoredCounter(t *testing.T, s *PebbleVectorStorage, namespace string) {
	t.Helper()
	_, closer, err := s.db.Get(schema.EncodeIDSequenceKey(namespace))
	if err == nil {
		_ = closer.Close()
	}
	require.ErrorIs(t, err, pebble.ErrNotFound, "the deleted namespace %q left a stored counter", namespace)
}

// allocators are the two ways to take IDs, each reduced to the IDs it issued.
var allocators = map[string]func(*PebbleVectorStorage, string) ([]uint64, error){
	"NextID": func(s *PebbleVectorStorage, ns string) ([]uint64, error) {
		id, err := s.NextID(ns)
		return []uint64{id}, err
	},
	"BatchAllocateIDs": func(s *PebbleVectorStorage, ns string) ([]uint64, error) {
		return s.BatchAllocateIDs(ns, 3)
	},
}

// TestPebbleVector_NextIDDuringNamespaceChanges allocates IDs while the
// namespace they come from is created and deleted: no access to the counters
// races, a call finds the namespace or reports it missing, and the last delete
// leaves no stored counter.
func TestPebbleVector_NextIDDuringNamespaceChanges(t *testing.T) {
	const rounds = 200
	ctx := context.Background()
	s := openCounterStore(t, t.TempDir())
	require.NoError(t, s.CreateNamespace(ctx, &NamespaceInfo{Name: "steady", Dimension: 2}))

	stop := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 2*len(allocators))
	for _, allocate := range allocators {
		for _, ns := range []string{"steady", "churned"} {
			wg.Go(func() {
				for {
					select {
					case <-stop:
						return
					default:
					}
					_, err := allocate(s, ns)
					if err != nil && (ns == "steady" || !errors.Is(err, ErrNamespaceNotFound)) {
						errs <- err
						return
					}
				}
			})
		}
	}

	for range rounds {
		if err := s.CreateNamespace(ctx, &NamespaceInfo{Name: "churned", Dimension: 2}); err != nil {
			errs <- err
			break
		}
		if err := s.DeleteNamespace(ctx, "churned"); err != nil {
			errs <- err
			break
		}
	}
	close(stop)
	wg.Wait()
	close(errs)
	require.NoError(t, <-errs)
	requireNoStoredCounter(t, s, "churned")
}

// TestPebbleVector_CounterStoredInOrder holds one caller's counter store while
// a second caller allocates: the counter found after a reopen is above every
// ID either was given.
func TestPebbleVector_CounterStoredInOrder(t *testing.T) {
	type result struct {
		ids []uint64
		err error
	}
	for name, allocate := range allocators {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := openCounterStore(t, dir)
			require.NoError(t, s.CreateNamespace(context.Background(), &NamespaceInfo{Name: "ns", Dimension: 2}))

			call := func() <-chan result {
				done := make(chan result, 1)
				go func() {
					ids, err := allocate(s, "ns")
					done <- result{ids, err}
				}()
				return done
			}
			entered, release := holdLeasedWrite(t)
			held := call()
			<-entered
			second := call()
			var after result
			select {
			case after = <-second:
				close(release)
			case <-time.After(overtakeWindow):
				close(release)
				after = <-second
			}
			first := <-held
			require.NoError(t, first.err)
			require.NoError(t, after.err)

			require.NoError(t, s.Close())
			next, err := openCounterStore(t, dir).NextID("ns")
			require.NoError(t, err)
			for _, id := range append(first.ids, after.ids...) {
				require.Greater(t, next, id, "an ID issued before the reopen is given out again")
			}
		})
	}
}

// TestPebbleVector_ConcurrentIDsUniqueAcrossReopen takes IDs from many callers
// at once, reopens the store and takes them again: no ID is issued twice.
func TestPebbleVector_ConcurrentIDsUniqueAcrossReopen(t *testing.T) {
	const callers = 50
	dir := t.TempDir()
	s := openCounterStore(t, dir)
	require.NoError(t, s.CreateNamespace(context.Background(), &NamespaceInfo{Name: "ns", Dimension: 2}))

	seen := make(map[uint64]struct{})
	for range 3 {
		var (
			wg     sync.WaitGroup
			mu     sync.Mutex
			issued []uint64
			failed error
		)
		for _, allocate := range allocators {
			for range callers {
				wg.Go(func() {
					ids, err := allocate(s, "ns")
					mu.Lock()
					defer mu.Unlock()
					issued = append(issued, ids...)
					failed = errors.Join(failed, err)
				})
			}
		}
		wg.Wait()
		require.NoError(t, failed)
		for _, id := range issued {
			require.NotContains(t, seen, id, "ID issued twice")
			seen[id] = struct{}{}
		}
		require.NoError(t, s.Close())
		s = openCounterStore(t, dir)
	}
	require.Len(t, seen, 3*callers*(1+3))
}

// TestPebbleVector_DeleteNamespaceLeavesNoCounter deletes a namespace while a
// caller's counter store is held in flight: the store does not write the
// counter back, and a namespace created again under the name starts at one.
func TestPebbleVector_DeleteNamespaceLeavesNoCounter(t *testing.T) {
	ctx := context.Background()
	for name, allocate := range allocators {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := openCounterStore(t, dir)
			require.NoError(t, s.CreateNamespace(ctx, &NamespaceInfo{Name: "ns", Dimension: 2}))

			entered, release := holdLeasedWrite(t)
			allocated := make(chan error, 1)
			go func() {
				_, err := allocate(s, "ns")
				allocated <- err
			}()
			<-entered
			deleted := make(chan error, 1)
			go func() { deleted <- s.DeleteNamespace(ctx, "ns") }()
			var deleteErr error
			select {
			case deleteErr = <-deleted:
				close(release)
			case <-time.After(overtakeWindow):
				close(release)
				deleteErr = <-deleted
			}
			require.NoError(t, deleteErr)
			require.NoError(t, <-allocated)
			requireNoStoredCounter(t, s, "ns")

			require.NoError(t, s.Close())
			s = openCounterStore(t, dir)
			requireNoStoredCounter(t, s, "ns")
			_, err := allocate(s, "ns")
			require.ErrorIs(t, err, ErrNamespaceNotFound)
			require.NoError(t, s.CreateNamespace(ctx, &NamespaceInfo{Name: "ns", Dimension: 2}))
			id, err := s.NextID("ns")
			require.NoError(t, err)
			require.Equal(t, uint64(1), id)
		})
	}
}
