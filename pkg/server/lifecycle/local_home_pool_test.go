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

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// putHome writes one record to id's home through the opener, as a request
// does.
func (f *homeFixture) putHome(tb testing.TB, id, key, value string) {
	tb.Helper()
	store, release, err := f.homes.OpenHome(context.Background(), f.barrier(tb, id))
	if err != nil {
		tb.Fatalf("OpenHome(%s): %v", id, err)
	}
	defer release()
	if err := store.Put(context.Background(), key, []byte(value)); err != nil {
		tb.Fatalf("Put(%s): %v", id, err)
	}
}

// wantHome checks a record of id's home through the opener.
func (f *homeFixture) wantHome(tb testing.TB, id, key, want string) {
	tb.Helper()
	store, release, err := f.homes.OpenHome(context.Background(), f.barrier(tb, id))
	if err != nil {
		tb.Fatalf("OpenHome(%s): %v", id, err)
	}
	defer release()
	if v, err := store.Get(context.Background(), key); err != nil || string(v) != want {
		tb.Fatalf("Get(%s) = %q, %v, want %q", id, v, err, want)
	}
}

// openHomes returns how many homes are open or closing.
func (f *homeFixture) openHomes() int {
	f.homes.mu.Lock()
	defer f.homes.mu.Unlock()
	return len(f.homes.homes) + len(f.homes.closing)
}

// blockBytes returns what the shared block cache holds.
func (f *homeFixture) blockBytes() int64 {
	f.homes.mu.Lock()
	defer f.homes.mu.Unlock()
	return f.homes.pool.caches.blocks.Metrics().Size
}

// homePebble returns the Pebble store of an open home.
func homePebble(t *testing.T, h *LocalTenantHome) *pebbleStorage.PebbleStorage {
	t.Helper()
	stg, ok := h.stg.(*pebbleStorage.PebbleStorage)
	if !ok {
		t.Fatalf("home store is %T, want a Pebble store", h.stg)
	}
	return stg
}

// TestHomePool_CacheIsShared checks that every home reads through one block
// cache and one file cache, sized by the node's storage section.
func TestHomePool_CacheIsShared(t *testing.T) {
	f := encryptedHomeFixture(t)
	f.homes.storage.CacheSize = 8 << 20
	var stores []*pebbleStorage.PebbleStorage
	for _, id := range []string{"acme", "globex"} {
		h := openHome(t, f.homes, f.addTenant(t, id))
		f.putHome(t, id, "record/1", id)
		stg := homePebble(t, h)
		if err := stg.Flush(); err != nil {
			t.Fatalf("Flush(%s): %v", id, err)
		}
		f.wantHome(t, id, "record/1", id)
		stores = append(stores, stg)
	}
	shared := f.homes.pool.caches
	if got := shared.blocks.MaxSize(); got != 8<<20 {
		t.Errorf("shared cache size = %d, want %d", got, 8<<20)
	}
	a, b := stores[0].Metrics(), stores[1].Metrics()
	if a.BlockCache.Size == 0 || a.BlockCache.Size != b.BlockCache.Size {
		t.Errorf("block cache sizes = %d and %d, want one nonzero size", a.BlockCache.Size, b.BlockCache.Size)
	}
	if a.FileCache.TableCount < 2 || a.FileCache.TableCount != b.FileCache.TableCount {
		t.Errorf("file cache tables = %d and %d, want the tables of both homes in each", a.FileCache.TableCount, b.FileCache.TableCount)
	}
}

// TestHomePool_IdleClosedAndReopened checks that the idle sweep closes an
// unused home, that its next use opens it again with its records, and that a
// full pool closes the home used longest ago.
func TestHomePool_IdleClosedAndReopened(t *testing.T) {
	t.Run("sweep", func(t *testing.T) {
		f := encryptedHomeFixture(t)
		f.homes.pool.idle = 20 * time.Millisecond
		f.addTenant(t, "acme")
		f.putHome(t, "acme", "record/1", "v1")
		waitFor(t, "the idle home to close", func() bool { return f.openHomes() == 0 })
		f.wantHome(t, "acme", "record/1", "v1")
	})
	t.Run("least recently used", func(t *testing.T) {
		f := encryptedHomeFixture(t)
		f.homes.pool.limit = 2
		for _, id := range []string{"t1", "t2", "t3"} {
			f.addTenant(t, id)
		}
		f.putHome(t, "t1", "record/1", "one")
		f.putHome(t, "t2", "record/1", "two")
		f.wantHome(t, "t1", "record/1", "one")
		f.putHome(t, "t3", "record/1", "three")
		if !f.homeIsOpen("t1") || f.homeIsOpen("t2") || !f.homeIsOpen("t3") {
			t.Errorf("open homes: t1=%t t2=%t t3=%t, want t2 closed", f.homeIsOpen("t1"), f.homeIsOpen("t2"), f.homeIsOpen("t3"))
		}
		f.wantHome(t, "t2", "record/1", "two")
		if n := f.openHomes(); n > 2 {
			t.Errorf("%d homes open, want at most 2", n)
		}
	})
	t.Run("concurrent tenants", func(t *testing.T) {
		f := encryptedHomeFixture(t)
		f.homes.pool.limit = 4
		const tenants = 8
		for i := range tenants {
			f.addTenant(t, fmt.Sprintf("t%d", i))
		}
		var wg sync.WaitGroup
		slots := make(chan struct{}, 4)
		for i := range tenants {
			wg.Go(func() {
				id := fmt.Sprintf("t%d", i)
				tb, err := f.reg.GetTenant(id)
				if err != nil {
					t.Errorf("GetTenant(%s): %v", id, err)
					return
				}
				for n := range 10 {
					slots <- struct{}{}
					store, release, err := f.homes.OpenHome(context.Background(), tb)
					if err == nil {
						err = store.Put(context.Background(), fmt.Sprintf("record/%d", n), []byte(id))
						release()
					}
					<-slots
					if err != nil {
						t.Errorf("write %d of %s: %v", n, id, err)
						return
					}
				}
			})
		}
		wg.Wait()
		for i := range tenants {
			f.wantHome(t, fmt.Sprintf("t%d", i), "record/9", fmt.Sprintf("t%d", i))
		}
	})
}

// TestHomePool_LeaseOrWatchKeepsOpen checks that neither the sweep nor a full
// pool closes a home with a lease, a watch or a request in flight, and that
// each closes once that use ends.
func TestHomePool_LeaseOrWatchKeepsOpen(t *testing.T) {
	ctx := context.Background()
	uses := map[string]func(t *testing.T, f *homeFixture, h *LocalTenantHome) (end func()){
		"lease": func(t *testing.T, _ *homeFixture, h *LocalTenantHome) func() {
			l, err := h.services.Lease.Grant(ctx, 3600)
			if err != nil {
				t.Fatalf("Grant: %v", err)
			}
			return func() {
				if err := h.services.Lease.Revoke(ctx, l.ID); err != nil {
					t.Fatalf("Revoke: %v", err)
				}
			}
		},
		"watch": func(t *testing.T, _ *homeFixture, h *LocalTenantHome) func() {
			w, err := h.services.Watch.Watch(ctx, "record/1")
			if err != nil {
				t.Fatalf("Watch: %v", err)
			}
			return func() { _ = w.Close() }
		},
		"request": func(t *testing.T, f *homeFixture, _ *LocalTenantHome) func() {
			_, release, err := f.homes.OpenHome(ctx, f.barrier(t, "busy"))
			if err != nil {
				t.Fatalf("OpenHome: %v", err)
			}
			return release
		},
	}
	for name, use := range uses {
		t.Run(name, func(t *testing.T) {
			f := encryptedHomeFixture(t)
			f.homes.pool.limit = 1
			f.addTenant(t, "other")
			end := use(t, f, openHome(t, f.homes, f.addTenant(t, "busy")))
			f.homes.pool.idle = 0
			f.homes.sweepIdle()
			if !f.homeIsOpen("busy") {
				t.Fatal("the sweep closed a home in use")
			}
			if _, _, err := f.homes.OpenHome(ctx, f.barrier(t, "other")); err == nil {
				t.Fatal("a full pool closed a home in use")
			}
			f.homes.mu.Lock()
			f.homes.pool.idle = time.Hour
			f.homes.mu.Unlock()
			end()
			waitFor(t, "the other home to open", func() bool {
				_, release, err := f.homes.OpenHome(ctx, f.barrier(t, "other"))
				if err == nil {
					release()
				}
				return err == nil
			})
			if f.homeIsOpen("busy") {
				t.Error("the home stayed open after its use ended")
			}
		})
	}
}

// TestHomePool_LimitReachedIsTyped checks the error of an open the limit
// refuses, and that a refused background open is made once a home is free.
func TestHomePool_LimitReachedIsTyped(t *testing.T) {
	f := encryptedHomeFixture(t)
	f.homes.pool.limit = 1
	f.homes.pool.idle = 20 * time.Millisecond
	f.addTenant(t, "acme")
	f.addTenant(t, "globex")
	_, release, err := f.homes.OpenHome(context.Background(), f.barrier(t, "acme"))
	if err != nil {
		t.Fatalf("OpenHome(acme): %v", err)
	}
	_, _, err = f.homes.OpenHome(context.Background(), f.barrier(t, "globex"))
	var limit *homePoolLimitError
	if !errors.As(err, &limit) || limit.Limit != 1 {
		t.Fatalf("OpenHome over the limit = %v, want homePoolLimitError with limit 1", err)
	}
	if !errors.Is(err, homecoord.ErrHomeUnavailable) {
		t.Errorf("OpenHome over the limit = %v, want it to be ErrHomeUnavailable", err)
	}
	var tenantErr *LocalTenantHomeError
	if !errors.As(err, &tenantErr) || tenantErr.TenantID != "globex" {
		t.Errorf("OpenHome over the limit = %v, want it to name globex", err)
	}
	f.homes.openInBackground(context.Background(), "globex")
	waitFor(t, "the refused background open to be kept", func() bool {
		f.homes.mu.Lock()
		defer f.homes.mu.Unlock()
		_, ok := f.homes.pool.waiting["globex"]
		return ok
	})
	release()
	waitFor(t, "the background open to be made", func() bool { return f.homeIsOpen("globex") })
}

// TestHomePool_SealLeavesNoBlocks checks that no plaintext block of a tenant
// stays in the shared cache once its barrier seals, whether its home is open
// or was closed for being idle, even when its tables were no longer in the
// file cache.
func TestHomePool_SealLeavesNoBlocks(t *testing.T) {
	for _, idle := range []bool{false, true} {
		t.Run(fmt.Sprintf("idle=%t", idle), func(t *testing.T) {
			f := encryptedHomeFixture(t)
			f.homes.pool.caches = &homeCaches{blocks: pebble.NewCache(8 << 20), files: pebble.NewFileCache(1, 1)}
			stg := homePebble(t, openHome(t, f.homes, f.addTenant(t, "acme")))
			for i := range 3 {
				key := fmt.Sprintf("record/%d", i)
				f.putHome(t, "acme", key, "secret")
				if err := stg.Flush(); err != nil {
					t.Fatalf("Flush: %v", err)
				}
			}
			for i := range 3 {
				f.wantHome(t, "acme", fmt.Sprintf("record/%d", i), "secret")
			}
			if idle {
				f.homes.pool.idle = 0
				f.homes.sweepIdle()
				if f.homeIsOpen("acme") {
					t.Fatal("the sweep left the idle home open")
				}
				t.Logf("%d bytes stay cached after the idle close", f.blockBytes())
			} else if f.blockBytes() == 0 {
				t.Fatal("the home cached no block, so the test proves nothing")
			}
			if err := f.reg.SealTenant("acme"); err != nil {
				t.Fatalf("SealTenant: %v", err)
			}
			if n := f.blockBytes(); n != 0 {
				t.Errorf("%d bytes of blocks stay cached after the seal, want none", n)
			}
		})
	}
}

// TestHomePool_MemoryHomesAreOutside checks that the limit closes no memory
// home.
func TestHomePool_MemoryHomesAreOutside(t *testing.T) {
	f := encryptedHomeFixture(t)
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{Backend: database.BackendMemory, Registry: f.reg})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes: %v", err)
	}
	t.Cleanup(func() { _ = homes.Close() })
	f.homes = homes
	homes.pool.limit = 1
	for _, id := range f.addTenants(t, 3) {
		f.putHome(t, id, "record/1", id)
	}
	if n := f.openHomes(); n != 3 {
		t.Errorf("%d memory homes open, want 3", n)
	}
	if homes.pool.caches != nil || homes.pool.sweep != nil {
		t.Error("a memory node made the shared caches or the sweep")
	}
}

// waitFor fails the test unless cond holds within ten seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// residentMB returns the memory this process holds after a collection, the
// caches and memtables Pebble keeps outside the Go heap included.
func residentMB(tb testing.TB) float64 {
	tb.Helper()
	debug.FreeOSMemory()
	statm, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		tb.Skipf("resident memory cannot be read here: %v", err)
	}
	var size, resident int
	if _, err := fmt.Sscan(string(statm), &size, &resident); err != nil {
		tb.Fatalf("statm: %v", err)
	}
	return float64(resident*os.Getpagesize()) / (1 << 20)
}

// addTenants adds n tenants and returns their names. Their barriers are
// initialized side by side, since each derives a key.
func (f *homeFixture) addTenants(tb testing.TB, n int) []string {
	tb.Helper()
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("tenant-%d", i)
		sealtest.ReserveVolumeTenant(tb, f.alloc, ids[i])
	}
	ctx := context.Background()
	errs := make([]error, n)
	next := make(chan int)
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := range next {
				if _, _, errs[i] = f.reg.RegisterVolumeTenant(ctx, ids[i], false); errs[i] == nil {
					errs[i] = f.reg.InitializeTenant(ctx, ids[i], seal.Credentials{})
				}
			}
		})
	}
	for i := range ids {
		next <- i
	}
	close(next)
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		tb.Fatalf("add %d tenants: %v", n, err)
	}
	return ids
}

// openHomeFiles counts this process's open files under the homes of ids.
func (f *homeFixture) openHomeFiles(tb testing.TB, ids []string) int {
	tb.Helper()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		tb.Skipf("open files cannot be counted here: %v", err)
	}
	dirs := make(map[string]bool, len(ids))
	for _, id := range ids {
		dirs[f.homes.HomeDir(id)] = true
	}
	n := 0
	for _, fd := range fds {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", fd.Name()))
		if err != nil {
			continue
		}
		for dir := target; dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
			if dirs[dir] {
				n++
				break
			}
		}
	}
	return n
}

// BenchmarkHomePool_ManyTenants reports what a node's homes hold with 10, 100
// and 1,000 tenants of one record each, and what a commit costs when ten of
// them are busy (hot) and when every one is written in turn (all), which past
// the limit opens a home per commit.
func BenchmarkHomePool_ManyTenants(b *testing.B) {
	for _, tenants := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			strategy, err := seal.NewSoftwareStrategy(context.Background(), []byte("home-pool-bench"))
			if err != nil {
				b.Fatalf("NewSoftwareStrategy: %v", err)
			}
			f := newHomeFixture(b, strategy)
			ids := f.addTenants(b, tenants)
			before := residentMB(b)
			for _, id := range ids {
				f.putHome(b, id, "record/1", id)
			}
			memory := residentMB(b) - before
			files := float64(f.openHomeFiles(b, ids))
			homes := float64(f.openHomes())
			for _, load := range []struct {
				name string
				ids  []string
			}{{"hot", ids[:10]}, {"all", ids}} {
				b.Run("commit="+load.name, func(b *testing.B) {
					for i := 0; b.Loop(); i++ {
						f.putHome(b, load.ids[i%len(load.ids)], "record/1", "v")
					}
					b.ReportMetric(memory, "resident-MB")
					b.ReportMetric(files, "open-files")
					b.ReportMetric(homes, "open-homes")
				})
			}
		})
	}
}
