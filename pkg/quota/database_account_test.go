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

package quota

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"testing"
)

// databaseStore is the durable side of the database accounts of every
// Accountant made from it: the members of a cluster, or a process before and
// after its restart.
type databaseStore struct {
	sizes    map[string]int64
	listed   []string
	readErr  error
	flushErr error
	listErr  error
	writes   int
}

func (s *databaseStore) flush(_ context.Context, _ string, changes map[string]DatabaseSizeChange) (map[string]int64, error) {
	if s.flushErr != nil {
		return nil, s.flushErr
	}
	s.writes++
	next := maps.Clone(s.sizes)
	if next == nil {
		next = map[string]int64{}
	}
	for database, change := range changes {
		size := change.Bytes
		if !change.Replace {
			size += next[database]
		}
		if size <= 0 {
			delete(next, database)
			continue
		}
		next[database] = size
	}
	s.sizes = next
	return next, nil
}

// member returns an Accountant over s that has admitted nothing yet.
func (s *databaseStore) member(t *testing.T) *Accountant {
	t.Helper()
	fu := newFakeUsage()
	a, err := NewAccountant(AccountantConfig{
		Quotas: fu.quotas,
		Flush:  fu.flush,
		DatabaseSizes: func(context.Context, string) (map[string]int64, error) {
			return s.sizes, s.readErr
		},
		FlushDatabases: s.flush,
		ListDatabases: func(context.Context, string) ([]string, error) {
			return s.listed, s.listErr
		},
	})
	if err != nil {
		t.Fatalf("NewAccountant: %v", err)
	}
	return a
}

func admitDatabase(t *testing.T, a *Accountant, database string, n int64) {
	t.Helper()
	if err := a.ReserveDatabase(context.Background(), "acme", database, 100, n); err != nil {
		t.Fatalf("ReserveDatabase(%d): %v", n, err)
	}
}

// requireDatabaseSize checks the size a counts for database, by the refusal a
// limit of 0 gives.
func requireDatabaseSize(t *testing.T, a *Accountant, database string, want int64) {
	t.Helper()
	var exceeded *ExceededError
	if err := a.ReserveDatabase(context.Background(), "acme", database, 0, 1); !errors.As(err, &exceeded) {
		t.Fatalf("ReserveDatabase at limit 0 = %v, want a refusal", err)
	}
	if exceeded.Current != want {
		t.Fatalf("size = %d, want %d", exceeded.Current, want)
	}
}

func TestDatabaseAccount_KeptAcrossARestart(t *testing.T) {
	one := DatabaseAccount("one", "1")
	two := DatabaseAccount("two", "1")
	store := &databaseStore{listed: []string{one, two}}
	before := store.member(t)
	admitDatabase(t, before, one, 90)
	admitDatabase(t, before, two, 10)
	before.ReleaseDatabase("acme", one, 10)
	before.Flush(context.Background())
	if store.writes != 1 {
		t.Errorf("flush wrote %d times, want once for the tenant", store.writes)
	}

	after := store.member(t)
	var exceeded *ExceededError
	err := after.ReserveDatabase(context.Background(), "acme", one, 100, 21)
	if !errors.As(err, &exceeded) || exceeded.Current != 80 || exceeded.Resource != ResourceDatabaseSizeBytes {
		t.Fatalf("write past the limit after a restart = %v, want a refusal at 80 bytes", err)
	}
	admitDatabase(t, after, one, 20)
	requireDatabaseSize(t, after, two, 10)
}

func TestDatabaseAccount_SeesAnotherMembersWrites(t *testing.T) {
	one := DatabaseAccount("one", "1")
	store := &databaseStore{listed: []string{one}}
	a, b := store.member(t), store.member(t)
	admitDatabase(t, a, one, 40)
	admitDatabase(t, b, one, 30)
	a.Flush(context.Background())
	b.Flush(context.Background())
	requireDatabaseSize(t, b, one, 70)

	// a admitted nothing since its flush, and reads b's bytes with the next.
	a.Flush(context.Background())
	requireDatabaseSize(t, a, one, 70)
	if store.sizes[one] != 70 {
		t.Errorf("durable size = %d, want 70", store.sizes[one])
	}
}

func TestDatabaseAccount_FailedFlushKeepsTheDelta(t *testing.T) {
	one := DatabaseAccount("one", "1")
	store := &databaseStore{listed: []string{one}, sizes: map[string]int64{one: 50}}
	a := store.member(t)
	admitDatabase(t, a, one, 30)
	for name, fail := range map[string]*error{"write": &store.flushErr, "read": &store.readErr} {
		*fail = errors.New(name)
		a.Flush(context.Background())
		requireDatabaseSize(t, a, one, 80)
		*fail = nil
		if store.sizes[one] != 50 {
			t.Fatalf("%s: durable size = %d, want 50", name, store.sizes[one])
		}
	}
	a.Flush(context.Background())
	a.Flush(context.Background())
	requireDatabaseSize(t, a, one, 80)
	if store.sizes[one] != 80 {
		t.Errorf("durable size = %d, want the delta added once", store.sizes[one])
	}
}

func TestDatabaseAccount_UnreadSizeIsReadAgain(t *testing.T) {
	one := DatabaseAccount("one", "1")
	store := &databaseStore{sizes: map[string]int64{one: 95}, readErr: errors.New("unavailable")}
	a := store.member(t)
	admitDatabase(t, a, one, 1)
	store.readErr = nil
	requireDatabaseSize(t, a, one, 96)
}

// A measured size replaces the durable one, whatever that held.
func TestDatabaseAccount_MeasuredSizeReplacesTheDurable(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "data.bin"), make([]byte, 30), 0o600); err != nil {
		t.Fatal(err)
	}
	one := DatabaseAccount("one", "1")
	store := &databaseStore{listed: []string{one}, sizes: map[string]int64{one: 90}}
	a := store.member(t)
	r, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Tenants: func(context.Context) ([]StorageTenant, error) {
			return []StorageTenant{{ID: "acme", Databases: []StorageDatabase{{Account: one, DataRoot: root}}}}, nil
		},
		SetUsage: func(context.Context, string, int64) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}

	store.flushErr = errors.New("unavailable")
	r.RunOnce(context.Background())
	requireDatabaseSize(t, a, one, 30)
	store.flushErr = nil
	admitDatabase(t, a, one, 5)
	a.Flush(context.Background())
	if store.sizes[one] != 35 {
		t.Errorf("durable size = %d, want the measured 30 and the 5 admitted since", store.sizes[one])
	}
	r.RunOnce(context.Background())
	requireDatabaseSize(t, store.member(t), one, 30)
}

func TestDatabaseAccount_GoesAwayWithItsDatabase(t *testing.T) {
	old, unnamed := DatabaseAccount("one", "1"), DatabaseAccount("two", "")
	store := &databaseStore{listed: []string{old}}
	a := store.member(t)
	admitDatabase(t, a, old, 40)
	admitDatabase(t, a, unnamed, 10)
	a.Flush(context.Background())

	// Databases that cannot be listed are not taken for dropped ones.
	store.listed, store.listErr = nil, errors.New("unavailable")
	a.Flush(context.Background())
	requireDatabaseSize(t, a, old, 40)
	store.listErr = nil
	admitDatabase(t, a, old, 5)
	a.Flush(context.Background())
	if want := map[string]int64{unnamed: 10}; !maps.Equal(store.sizes, want) {
		t.Errorf("durable sizes = %v, want %v", store.sizes, want)
	}
	requireDatabaseSize(t, a, old, 0)
}

func TestDropDatabase_RemovesTheAccount(t *testing.T) {
	one := DatabaseAccount("one", "")
	store := &databaseStore{}
	a := store.member(t)
	admitDatabase(t, a, one, 40)
	a.Flush(context.Background())
	for name, fail := range map[string]*error{"write": &store.flushErr, "read": &store.readErr} {
		*fail = errors.New(name)
		if err := a.DropDatabase(context.Background(), "acme", one); !errors.Is(err, *fail) {
			t.Fatalf("%s: DropDatabase = %v, want the error", name, err)
		}
		requireDatabaseSize(t, a, one, 0)
		*fail = nil
	}
	// The next flush removes what the failed drop left.
	a.Flush(context.Background())
	if len(store.sizes) != 0 {
		t.Errorf("durable sizes = %v, want none", store.sizes)
	}

	admitDatabase(t, a, one, 20)
	a.Flush(context.Background())
	writes := store.writes
	for range 2 {
		if err := a.DropDatabase(context.Background(), "acme", one); err != nil {
			t.Fatalf("DropDatabase: %v", err)
		}
	}
	if len(store.sizes) != 0 || store.writes != writes+1 {
		t.Errorf("durable sizes = %v after %d writes, want none after one", store.sizes, store.writes-writes)
	}
	requireDatabaseSize(t, a, one, 0)
}

// Without a durable side the account is the process's own.
func TestDropDatabase_InMemory(t *testing.T) {
	a := newTestAccountant(t, newFakeUsage())
	admitDatabase(t, a, "one", 40)
	a.Flush(context.Background())
	if err := a.FlushDatabases(context.Background(), "acme"); err != nil {
		t.Fatalf("FlushDatabases: %v", err)
	}
	requireDatabaseSize(t, a, "one", 40)
	if err := a.DropDatabase(context.Background(), "acme", "one"); err != nil {
		t.Fatalf("DropDatabase: %v", err)
	}
	requireDatabaseSize(t, a, "one", 0)
}
