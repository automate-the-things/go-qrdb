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

package seal

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// fetchedBackend runs onFetch once a Get or a Scan of a/ has the ciphertext
// and before the barrier sees it.
type fetchedBackend struct {
	*MemoryBackend
	onFetch atomic.Pointer[func()]
}

func (f *fetchedBackend) fetched() {
	if hook := f.onFetch.Swap(nil); hook != nil {
		(*hook)()
	}
}

func (f *fetchedBackend) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := f.MemoryBackend.Get(ctx, key)
	f.fetched()
	return value, err
}

func (f *fetchedBackend) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	// Collected first: MemoryBackend holds its lock while it calls back.
	var found []kvstore.KV
	err := f.MemoryBackend.Scan(ctx, prefix, func(key string, value []byte) error {
		found = append(found, kvstore.KV{Key: key, Value: bytes.Clone(value)})
		return nil
	})
	if err != nil {
		return err
	}
	if prefix == "a/" {
		f.fetched()
	}
	for _, kv := range found {
		if err := fn(kv.Key, kv.Value); err != nil {
			return err
		}
	}
	return nil
}

// PutAllIfAllUnchanged makes the batch reachable. No test here applies one.
func (f *fetchedBackend) PutAllIfAllUnchanged(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) {
	return false, nil
}

// TestRetireUnreferencedEpochs_ReadBetweenFetchAndDecrypt pauses each kind of
// read once it has a ciphertext, and rewrites the value so that no scan finds
// the old epoch. The epoch must outlive the read, and go afterwards.
func TestRetireUnreferencedEpochs_ReadBetweenFetchAndDecrypt(t *testing.T) {
	ctx := context.Background()
	const key = "a/key"
	old, next := []byte("old"), []byte("next")
	for name, read := range map[string]func(b *StorageBarrier) error{
		"Get": func(b *StorageBarrier) error {
			got, err := b.Get(ctx, key)
			if err == nil && !bytes.Equal(got, old) {
				err = errors.New("wrong value")
			}
			return err
		},
		"Scan": func(b *StorageBarrier) error {
			return b.Scan(ctx, "a/", func(string, []byte) error { return nil })
		},
		"CompareAndDelete": func(b *StorageBarrier) error {
			_, err := b.CompareAndDelete(ctx, key, old)
			return err
		},
		"CompareAndSwap": func(b *StorageBarrier) error {
			_, err := b.CompareAndSwap(ctx, key, old, next)
			return err
		},
		"PutAllIfAllUnchanged": func(b *StorageBarrier) error {
			_, err := b.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: key, Value: old}}, nil)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fetchedBackend{MemoryBackend: NewMemoryBackend()}
			b := openRetireTenant(t, store, "a")
			if err := b.Put(ctx, key, old); err != nil {
				t.Fatalf("Put: %v", err)
			}
			rotateEpoch(t, b)

			entered, release := make(chan struct{}), make(chan struct{})
			hook := func() {
				close(entered)
				<-release
			}
			store.onFetch.Store(&hook)
			done := make(chan error, 1)
			go func() { done <- read(b) }()
			<-entered

			// A write and another read go on while the retirement waits.
			if err := b.Put(ctx, key, next); err != nil {
				t.Fatalf("Put beside a read: %v", err)
			}
			b.retirement.readWait = 20 * time.Millisecond
			wantRetired(t, b, 0)
			ended, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
			defer cancel()
			b.retirement.readWait = 0
			if purged, err := b.RetireUnreferencedEpochs(ended); purged != 0 || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("retire until the context ends = (%d, %v), want (0, %v)", purged, err, context.DeadlineExceeded)
			}
			if got, err := b.Get(ctx, key); err != nil || !bytes.Equal(got, next) {
				t.Errorf("Get beside a paused read = (%q, %v), want %q", got, err, next)
			}

			close(release)
			if err := <-done; err != nil {
				t.Fatalf("the read lost its epoch: %v", err)
			}
			wantRetired(t, b, 1)
		})
	}
}

// TestRetireUnreferencedEpochs_WaitsForRead has the paused read end while the
// retirement waits for it: one call is enough.
func TestRetireUnreferencedEpochs_WaitsForRead(t *testing.T) {
	b := openRetireTenant(t, NewMemoryBackend(), "a")
	rotateEpoch(t, b)
	turn := b.retirement.reads.begin()
	wantRetired(t, b, 1, func(context.Context, func(uint64)) error {
		time.AfterFunc(10*time.Millisecond, func() { b.retirement.reads.end(turn) })
		return nil
	})
}

// TestRetireUnreferencedEpochs_SourceReadsBarrier has a source read and write
// through the barrier that is retiring: it must not wait for itself.
func TestRetireUnreferencedEpochs_SourceReadsBarrier(t *testing.T) {
	b := openRetireTenant(t, NewMemoryBackend(), "a")
	rotateEpoch(t, b)
	wantRetired(t, b, 1, func(ctx context.Context, _ func(uint64)) error {
		if err := b.Put(ctx, "a/key", []byte("value")); err != nil {
			return err
		}
		return b.Scan(ctx, "a/", func(key string, _ []byte) error {
			_, err := b.Get(ctx, key)
			return err
		})
	})
}

// TestRetireUnreferencedEpochs_OneAtATime starts a second retirement while a
// source of the first runs. The second must not choose its epochs before the
// first has purged.
func TestRetireUnreferencedEpochs_OneAtATime(t *testing.T) {
	b := openRetireTenant(t, NewMemoryBackend(), "a")
	rotateEpoch(t, b)
	scanned := false
	scan := func(context.Context, func(uint64)) error {
		scanned = true
		return nil
	}
	wantRetired(t, b, 1, func(ctx context.Context, _ func(uint64)) error {
		short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		if purged, err := b.RetireUnreferencedEpochs(short, scan); purged != 0 || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("second retirement = (%d, %v), want (0, %v)", purged, err, context.DeadlineExceeded)
		}
		if scanned {
			t.Error("the second retirement scanned while the first was running")
		}
		return nil
	})
	wantRetired(t, b, 0, scan)
}

// TestRetireUnreferencedEpochs_Concurrent retires from several goroutines
// beside reads, writes and rotations. An epoch someone else pins must stay,
// and every read must succeed.
func TestRetireUnreferencedEpochs_Concurrent(t *testing.T) {
	ctx := context.Background()
	b := openRetireTenant(t, NewMemoryBackend(), "a")
	held, err := b.Encrypt([]byte("held"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	b.unstored.done(1)
	b.EpochBarrier().RegisterInFlightEpoch(1)
	if err := b.Put(ctx, "a/key", []byte("value")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var wg sync.WaitGroup
	loop := func(step func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if err := step(); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for range 3 {
		loop(func() error { _, err := b.RetireUnreferencedEpochs(ctx); return err })
		loop(func() error { _, err := b.Get(ctx, "a/key"); return err })
	}
	loop(func() error { return b.Put(ctx, "a/key", []byte("value")) })
	loop(func() error {
		// A rotation refused because the root key is being written is retried
		// by its caller.
		if _, err := b.EpochBarrier().Rotate(ctx); err != nil && !errors.Is(err, ErrRootKeyWriteInProgress) {
			return err
		}
		return nil
	})
	wg.Wait()
	if _, err := b.Decrypt(held); err != nil {
		t.Fatalf("an epoch pinned in flight was retired: %v", err)
	}
}

// TestRetireUnreferencedEpochs_ReopenedDuringScan reopens the barrier while a
// source of its retirement runs. The purge must not happen: it would write
// the older instance's root key over the newer one's.
func TestRetireUnreferencedEpochs_ReopenedDuringScan(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBackend()
	b := openRetireTenant(t, store, "a")
	record, err := b.Encrypt([]byte("record"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	b.unstored.done(1)
	rotateEpoch(t, b)

	var reopened *StorageBarrier
	wantRetired(t, b, 0, func(context.Context, func(uint64)) error {
		reopened = reopenSibling(t, b, "pass-a")
		return nil
	})
	if _, err := b.Decrypt(record); err != nil {
		t.Errorf("the original purged beside a reopened barrier: %v", err)
	}
	if err := reopened.Put(ctx, "a/key", []byte("value")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := reopened.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if got, err := openRetireTenant(t, store, "a").Get(ctx, "a/key"); err != nil || string(got) != "value" {
		t.Fatalf("Get after a restart = (%q, %v), want what the reopened barrier wrote", got, err)
	}
}

func reopenSibling(t *testing.T, b *StorageBarrier, passphrase string) *StorageBarrier {
	t.Helper()
	strategy, err := NewSoftwareStrategy(context.Background(), []byte(passphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	reopened, err := b.ReopenKeyed(context.Background(), strategy, Credentials{})
	if err != nil {
		t.Fatalf("ReopenKeyed: %v", err)
	}
	return reopened
}

// TestRetireUnreferencedEpochs_AfterFailedReopen reopens with the wrong
// passphrase. No second barrier exists, so the original retires as before. A
// failure beside a barrier that did reopen changes nothing.
func TestRetireUnreferencedEpochs_AfterFailedReopen(t *testing.T) {
	ctx := context.Background()
	b := openRetireTenant(t, NewMemoryBackend(), "a")
	wrong, err := NewSoftwareStrategy(ctx, []byte("wrong"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	fail := func() {
		t.Helper()
		if _, err := b.ReopenKeyed(ctx, wrong, Credentials{}); err == nil {
			t.Fatal("ReopenKeyed opened with the wrong passphrase")
		}
	}
	rotateEpoch(t, b)
	fail()
	wantRetired(t, b, 1)

	rotateEpoch(t, b)
	reopenSibling(t, b, "pass-a")
	fail()
	wantRetired(t, b, 0)
}
