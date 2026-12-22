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

package statemachine

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	filestore "github.com/jeremyhahn/go-qrdb/pkg/storage/file"
)

// snapshotPairsKeys is past the 10,000-key default a backend Scan substitutes
// for an unbounded PrefixQuery, so a snapshot cut there is caught.
const snapshotPairsKeys = 10_001

// TestKVSnapshotPairs_EveryKeyWithItsLease: on the backends that read one
// point-in-time view, a SnapshotPairsQuery returns every key under the
// prefix in key order, past any key-count default, each with the lease the
// view binds it to and without the lease table's own records; the byte
// bound stops the read, charged without the uncharged leading bytes. The
// other backends refuse it rather than answer from a non-atomic read.
func TestKVSnapshotPairs_EveryKeyWithItsLease(t *testing.T) {
	for name, mk := range leaseBackends() {
		t.Run(name, func(t *testing.T) {
			s := newLeaseSM(t, mk())
			if name != "standard" && name != "disk" {
				_, err := s.k.Lookup(&SnapshotPairsQuery{})
				var unsupported *SnapshotPairsUnsupportedError
				if !errors.As(err, &unsupported) {
					t.Fatalf("err = %v, want *SnapshotPairsUnsupportedError", err)
				}
				return
			}
			for i := range snapshotPairsKeys {
				s.apply(mustEncode(kv.EncodePut(fmt.Appendf(nil, "ns/k%05d", i), []byte("v"))))
			}
			s.apply(mustEncode(kv.EncodePut([]byte("other"), []byte("x"))))
			id := s.grant(30)
			s.putLeased("ns/leased", "v", id)

			res, err := s.k.Lookup(&SnapshotPairsQuery{Prefix: []byte("ns/")})
			if err != nil {
				t.Fatalf("snapshot: %v", err)
			}
			pairs := res.([]SnapshotPair)
			if len(pairs) != snapshotPairsKeys+1 {
				t.Fatalf("pairs = %d, want every one of %d", len(pairs), snapshotPairsKeys+1)
			}
			for i := 1; i < len(pairs); i++ {
				if string(pairs[i-1].Key) >= string(pairs[i].Key) {
					t.Fatalf("pairs out of key order at %d: %q, %q", i, pairs[i-1].Key, pairs[i].Key)
				}
			}
			last := pairs[len(pairs)-1]
			if string(last.Key) != "ns/leased" || last.Lease != id || pairs[0].Lease != 0 {
				t.Fatalf("last = %q on lease %d, first on %d; want ns/leased on %d, first on none", last.Key, last.Lease, pairs[0].Lease, id)
			}

			all, err := s.k.Lookup(&SnapshotPairsQuery{})
			if err != nil || len(all.([]SnapshotPair)) != snapshotPairsKeys+2 {
				t.Fatalf("whole keyspace: %v pairs, err %v; want the client keys only", len(all.([]SnapshotPair)), err)
			}

			// Each "ns/kNNNNN"="v" pair is 10 bytes, 7 with "ns/" uncharged.
			var tooLarge *SnapshotPairsTooLargeError
			_, err = s.k.Lookup(&SnapshotPairsQuery{Prefix: []byte("ns/"), MaxBytes: 25})
			if !errors.As(err, &tooLarge) || tooLarge.Read != 30 {
				t.Fatalf("bounded read: err = %v, want *SnapshotPairsTooLargeError at 30 bytes", err)
			}
			_, err = s.k.Lookup(&SnapshotPairsQuery{Prefix: []byte("ns/"), MaxBytes: 25, Uncharged: 3})
			if !errors.As(err, &tooLarge) || tooLarge.Read != 28 {
				t.Fatalf("uncharged read: err = %v, want *SnapshotPairsTooLargeError at 28 bytes", err)
			}
		})
	}
}

// TestSnapshotPairsQuery_OtherStateMachinesRefuse: the fast and regular
// state machines, which have no point-in-time view with lease bindings,
// refuse the query.
func TestSnapshotPairsQuery_OtherStateMachinesRefuse(t *testing.T) {
	var unsupported *SnapshotPairsUnsupportedError
	if _, err := NewRegularStateMachine().Lookup(context.Background(), &SnapshotPairsQuery{}); !errors.As(err, &unsupported) {
		t.Fatalf("regular: err = %v, want *SnapshotPairsUnsupportedError", err)
	}
}

// TestSnapshotPairs_EagerSnapshotStoresRefuse: the disk backend and the
// storage-backed engine over the file engine, whose Snapshot loads every
// entry of the store by a directory walk a write can overlap, refuse the
// query rather than load the store past the byte bound or answer a mixed
// view.
func TestSnapshotPairs_EagerSnapshotStoresRefuse(t *testing.T) {
	store, err := filestore.New(t.TempDir())
	if err != nil {
		t.Fatalf("file store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Set([]byte("ns/k"), []byte("v")); err != nil {
		t.Fatalf("put: %v", err)
	}
	var unsupported *SnapshotPairsUnsupportedError
	if _, err := SnapshotPairsOfStorage(store, &SnapshotPairsQuery{Prefix: []byte("ns/"), MaxBytes: 1}); !errors.As(err, &unsupported) {
		t.Fatalf("storage engine: err = %v, want *SnapshotPairsUnsupportedError", err)
	}
	s := newLeaseSM(t, NewDiskBackend(store))
	if _, err := s.k.Lookup(&SnapshotPairsQuery{Prefix: []byte("ns/")}); !errors.As(err, &unsupported) {
		t.Fatalf("disk backend: err = %v, want *SnapshotPairsUnsupportedError", err)
	}
}
