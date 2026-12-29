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

package holds

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// faultyKV fails the operations given an error, and runs beforeDelete ahead
// of each CompareAndDelete and afterDelete behind it.
type faultyKV struct {
	kvstore.AtomicKVStore
	getErr, putErr, deleteErr error
	beforeDelete, afterDelete func()
}

func (f *faultyKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.AtomicKVStore.Get(ctx, key)
}

func (f *faultyKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if f.putErr != nil {
		return false, f.putErr
	}
	return f.AtomicKVStore.PutIfAbsent(ctx, key, value)
}

func (f *faultyKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if f.beforeDelete != nil {
		f.beforeDelete()
	}
	if f.deleteErr != nil {
		return false, f.deleteErr
	}
	if f.afterDelete != nil {
		defer f.afterDelete()
	}
	return f.AtomicKVStore.CompareAndDelete(ctx, key, expected)
}

func newTestStore(t *testing.T, kv kvstore.AtomicKVStore) *Store {
	t.Helper()
	s, err := NewStore(kv)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return s
}

func mustPut(t *testing.T, s *Store, r Record) {
	t.Helper()
	stored, err := s.PutIfAbsent(context.Background(), r)
	if err != nil || !stored {
		t.Fatalf("PutIfAbsent(%+v) = %v, %v, want it written", r.ID, stored, err)
	}
}

func requireHold(t *testing.T, s *Store, want Record) {
	t.Helper()
	got, ok, err := s.Get(context.Background(), want.ID)
	if err != nil || !ok {
		t.Fatalf("Get(%+v) = %v, %v, want the hold", want.ID, ok, err)
	}
	if got != want {
		t.Fatalf("Get = %+v, want %+v", got, want)
	}
}

func TestStore_PutIfAbsentKeepsTheStandingRecord(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, kvstore.NewMemoryKVStore())
	first := testRecord("tenant", "acme", "billing")
	if _, ok, err := s.Get(ctx, first.ID); ok || err != nil {
		t.Fatalf("Get before any hold = %v, %v, want none", ok, err)
	}
	mustPut(t, s, first)

	second := first
	second.Reason = "abuse"
	second.RequestedBy = "bob"
	second.PlacedAt = placedAt.Add(time.Hour)
	stored, err := s.PutIfAbsent(ctx, second)
	if err != nil {
		t.Fatalf("PutIfAbsent over a standing hold: %v", err)
	}
	if stored {
		t.Fatal("PutIfAbsent over a standing hold reported a write")
	}
	requireHold(t, s, first)

	// Another source's hold on the same target is a record of its own.
	other := testRecord("tenant", "acme", "abuse")
	mustPut(t, s, other)
	requireHold(t, s, first)
	requireHold(t, s, other)
}

func TestStore_RemoveDeletesOnlyTheNamedSource(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, kvstore.NewMemoryKVStore())
	named := testRecord("tenant", "acme", "billing")
	kept := []Record{
		testRecord("tenant", "acme", "abuse"),
		testRecord("tenant", "acme", "billing/eu"),
		testRecord("tenant", "globex", "billing"),
		testRecord("peer", "acme", "billing"),
	}
	mustPut(t, s, named)
	for _, r := range kept {
		mustPut(t, s, r)
	}

	if removed, err := s.Remove(ctx, named.ID); err != nil || !removed {
		t.Fatalf("Remove = %v, %v, want it removed", removed, err)
	}
	if _, ok, err := s.Get(ctx, named.ID); ok || err != nil {
		t.Fatalf("Get after Remove = %v, %v, want none", ok, err)
	}
	for _, r := range kept {
		requireHold(t, s, r)
	}
	if removed, err := s.Remove(ctx, named.ID); err != nil || removed {
		t.Fatalf("a second Remove = %v, %v, want no change and no error", removed, err)
	}
}

func TestStore_RemoveReadsAgainWhenTheRecordChanges(t *testing.T) {
	ctx := context.Background()
	mem := kvstore.NewMemoryKVStore()
	r := testRecord("tenant", "acme", "billing")
	key := mustKey(t, r.ID)
	_, replaced, err := testRecord("tenant", "acme", "billing").Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	replaced = []byte(strings.Replace(string(replaced), "unpaid", "abuse", 1))

	calls := 0
	faulty := &faultyKV{AtomicKVStore: mem}
	faulty.beforeDelete = func() {
		calls++
		if calls == 1 {
			if err := mem.Put(ctx, key, replaced); err != nil {
				t.Errorf("Put: %v", err)
			}
		}
	}
	s := newTestStore(t, faulty)
	mustPut(t, s, r)
	if removed, err := s.Remove(ctx, r.ID); err != nil || !removed {
		t.Fatalf("Remove = %v, %v, want it removed", removed, err)
	}
	if calls != 2 {
		t.Fatalf("CompareAndDelete ran %d times, want 2", calls)
	}

	// A caller that has gone away does not read again.
	mustPut(t, s, r)
	cancelled, cancel := context.WithCancel(ctx)
	calls = 0
	replace := faulty.beforeDelete
	faulty.beforeDelete = func() { replace(); cancel() }
	if _, err := s.Remove(cancelled, r.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("Remove under a cancelled context error = %v, want context.Canceled", err)
	}
}

// A record that changes at every attempt ends in an error, not in a loop, even
// for a caller without a deadline.
func TestStore_RemoveGivesUpOnARecordThatKeepsChanging(t *testing.T) {
	ctx := context.Background()
	mem := kvstore.NewMemoryKVStore()
	r := testRecord("tenant", "acme", "billing")
	key := mustKey(t, r.ID)
	calls := 0
	s := newTestStore(t, &faultyKV{AtomicKVStore: mem, beforeDelete: func() {
		calls++
		if calls > maxRemoveAttempts {
			return // let an unbounded Remove end, and fail below
		}
		next := r
		next.PlacedAt = placedAt.Add(time.Duration(calls) * time.Second)
		_, value, err := next.Encode()
		if err != nil {
			t.Errorf("Encode: %v", err)
		}
		if err := mem.Put(ctx, key, value); err != nil {
			t.Errorf("Put: %v", err)
		}
	}})
	mustPut(t, s, r)
	removed, err := s.Remove(ctx, r.ID)
	var storeErr *StoreError
	if removed || !errors.As(err, &storeErr) || storeErr.Op != "delete" || !errors.Is(err, errRecordChanging) {
		t.Fatalf("Remove = %v, %v, want a StoreError of the changing record", removed, err)
	}
	if _, ok, err := s.Get(ctx, r.ID); !ok || err != nil {
		t.Fatalf("Get after Remove gave up = %v, %v, want the hold standing", ok, err)
	}
}

func TestStore_ReportsRefusalsAndFaults(t *testing.T) {
	ctx := context.Background()
	var required *StoreRequiredError
	if _, err := NewStore(nil); !errors.As(err, &required) || required.Error() == "" {
		t.Errorf("NewStore(nil) error = %v, want a StoreRequiredError", err)
	}

	r := testRecord("tenant", "acme", "billing")
	key := mustKey(t, r.ID)
	mem := kvstore.NewMemoryKVStore()
	s := newTestStore(t, mem)
	var invalid *InvalidFieldError
	if _, err := s.PutIfAbsent(ctx, Record{}); !errors.As(err, &invalid) {
		t.Errorf("PutIfAbsent of an empty record error = %v, want an InvalidFieldError", err)
	}
	if _, _, err := s.Get(ctx, ID{}); !errors.As(err, &invalid) {
		t.Errorf("Get of an empty id error = %v, want an InvalidFieldError", err)
	}
	if _, err := s.Remove(ctx, ID{}); !errors.As(err, &invalid) {
		t.Errorf("Remove of an empty id error = %v, want an InvalidFieldError", err)
	}

	// A record that does not read is an error, not "no hold", and its source
	// can still lift it.
	if err := mem.Put(ctx, key, []byte("{}")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var malformed *MalformedRecordError
	if _, _, err := s.Get(ctx, r.ID); !errors.As(err, &malformed) {
		t.Errorf("Get of a malformed record error = %v, want a MalformedRecordError", err)
	}
	if removed, err := s.Remove(ctx, r.ID); err != nil || !removed {
		t.Errorf("Remove of a malformed record = %v, %v, want it removed", removed, err)
	}

	mustPut(t, s, r)
	fault := errors.New("no quorum")
	requireFault := func(op string, err error) {
		t.Helper()
		var storeErr *StoreError
		if !errors.As(err, &storeErr) || storeErr.Op != op || storeErr.Key != key || !errors.Is(err, fault) {
			t.Errorf("error = %v, want a StoreError of %s with its cause", err, op)
		} else if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not name the key", err)
		}
	}
	_, err := newTestStore(t, &faultyKV{AtomicKVStore: mem, putErr: fault}).PutIfAbsent(ctx, r)
	requireFault("put", err)
	_, _, err = newTestStore(t, &faultyKV{AtomicKVStore: mem, getErr: fault}).Get(ctx, r.ID)
	requireFault("get", err)
	_, err = newTestStore(t, &faultyKV{AtomicKVStore: mem, getErr: fault}).Remove(ctx, r.ID)
	requireFault("get", err)
	_, err = newTestStore(t, &faultyKV{AtomicKVStore: mem, deleteErr: fault}).Remove(ctx, r.ID)
	requireFault("delete", err)
}
