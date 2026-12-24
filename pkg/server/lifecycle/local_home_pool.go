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
	"fmt"
	"runtime"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

const (
	// defaultMaxOpenHomes is the limit of open homes when
	// storage.max_open_homes is zero.
	defaultMaxOpenHomes = 128
	// defaultHomeIdle is how long a home stays open with no operation, lease
	// or watch before the pool closes it.
	defaultHomeIdle = 5 * time.Minute
	// homeOwnFiles is how many files an open home holds outside the shared
	// file cache (its log, manifest, lock, options and directories): the
	// allowance Pebble itself makes per database, for the home's engine and
	// for its vectors.
	homeOwnFiles = 20
	// minSharedHomeFiles is the least number of tables the shared file cache
	// holds open, however small the open-file budget is.
	minSharedHomeFiles = 64
)

// homePool bounds what the homes of a node hold in memory and in open files,
// however many tenants there are: every home reads through one block cache
// and one file cache, at most limit homes are open, and a home nothing uses
// is closed after idle and opened again on its next use. Memory homes are
// outside it: they hold no file and no block, and their records are what the
// close would have to keep. LocalTenantHomes.mu guards every field.
type homePool struct {
	limit int
	idle  time.Duration
	// caches is nil until the first home opens, and after Close.
	caches *homeCaches
	// sweep closes idle homes; it is armed while a home is open.
	sweep *time.Timer
	// waiting names the tenants whose background open the limit refused: the
	// sweep tries them again, so their lease sweepers run once a home closes.
	waiting map[string]struct{}
}

// homePoolLimitError is returned by an open of a tenant's home while the
// node has storage.max_open_homes homes open and every one is in use. It is
// a homecoord.ErrHomeUnavailable: the open succeeds once a home is idle.
type homePoolLimitError struct {
	Limit int
}

// Error implements error.
func (e *homePoolLimitError) Error() string {
	return fmt.Sprintf("lifecycle: all %d open tenant homes are in use (storage.max_open_homes)", e.Limit)
}

// Unwrap reports the limit as an unavailable home.
func (e *homePoolLimitError) Unwrap() error { return homecoord.ErrHomeUnavailable }

// homeEvictingError tells openHome to wait until the pool has closed a home,
// then to try again; it never leaves openHome.
type homeEvictingError struct {
	gone <-chan struct{}
}

// Error implements error.
func (e *homeEvictingError) Error() string { return "lifecycle: an idle tenant home is closing" }

// homeCaches is the block cache and the file cache the homes share. It is
// the pebbleStorage.OpenHook that opens a home over them.
type homeCaches struct {
	blocks *pebble.Cache
	files  *pebble.FileCache
}

// Validate implements pebbleStorage.OpenHook.
func (c *homeCaches) Validate(*pebbleStorage.Config) error { return nil }

// Apply implements pebbleStorage.OpenHook: the store reads through the shared
// caches, and the cache its own configuration made is dropped.
func (c *homeCaches) Apply(o *pebble.Options) {
	if o.Cache != nil {
		o.Cache.Unref()
	}
	o.Cache = c.blocks
	o.FileCache = c.files
}

// AfterOpen implements pebbleStorage.OpenHook.
func (c *homeCaches) AfterOpen(*pebble.DB, vfs.FS, string) error { return nil }

// purge drops every block from the cache. Blocks are plaintext, and closing a
// store drops only those of the tables it still had open, so a seal purges
// the cache to leave none of its tenant's behind; the other homes read
// theirs again. Reserving the whole cache is how Pebble's API empties one.
func (c *homeCaches) purge() {
	c.blocks.Reserve(int(c.blocks.MaxSize()))()
}

// cachesLocked returns the shared caches, making them on first use from the
// node's storage section: cache_size for the blocks, and max_open_files, less
// what limit homes hold themselves, for the tables. The caller holds l.mu.
func (l *LocalTenantHomes) cachesLocked() *homeCaches {
	if l.pool.caches == nil {
		cfg := localPebbleConfig("", nil, l.storage)
		files := max(cfg.MaxOpenFiles-homeOwnFiles*l.pool.limit, minSharedHomeFiles)
		l.pool.caches = &homeCaches{
			blocks: pebble.NewCache(cfg.CacheSize),
			files:  pebble.NewFileCache(runtime.GOMAXPROCS(0), files),
		}
	}
	return l.pool.caches
}

// releaseCaches stops the sweep and drops the shared caches, once every home
// is closed.
func (l *LocalTenantHomes) releaseCaches() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pool.sweep != nil {
		l.pool.sweep.Stop()
	}
	if c := l.pool.caches; c != nil {
		l.pool.caches = nil
		c.files.Unref()
		c.blocks.Unref()
	}
}

// purgeBlocks empties the shared block cache, if there is one.
func (l *LocalTenantHomes) purgeBlocks() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pool.caches != nil {
		l.pool.caches.purge()
	}
}

// makeRoomLocked is called before a home opens. It returns nothing while the
// pool has room; else the idle home used longest ago, detached, for the
// caller to close; else homeEvictingError while such a close runs, and
// homePoolLimitError when every open home is in use. The caller holds l.mu.
func (l *LocalTenantHomes) makeRoomLocked() (*LocalTenantHome, error) {
	if l.backend == database.BackendMemory || len(l.homes)+len(l.closing) < l.pool.limit {
		return nil, nil
	}
	var victim *LocalTenantHome
	var oldest time.Time
	for _, h := range l.homes {
		if since, idle := h.idleSince(); idle && (victim == nil || since.Before(oldest)) {
			victim, oldest = h, since
		}
	}
	if victim != nil {
		l.evictLocked(victim)
		return victim, nil
	}
	for _, h := range l.closing {
		if h.gone != nil {
			return nil, &homeEvictingError{gone: h.gone}
		}
	}
	return nil, &homePoolLimitError{Limit: l.pool.limit}
}

// evictLocked detaches h, idle, for the pool to close: an open of its tenant
// waits for that close instead of failing. The caller holds l.mu.
func (l *LocalTenantHomes) evictLocked(h *LocalTenantHome) {
	h.gone = make(chan struct{})
	l.detachLocked(h)
}

// closeEvicted closes h, which evictLocked detached. A failure belongs to
// h's tenant, not to the caller that needed the room, so it is logged.
func (l *LocalTenantHomes) closeEvicted(h *LocalTenantHome) {
	if err := l.closeDetached(h, nil); err != nil {
		l.logger.Error("closing an idle tenant home failed", "tenant", h.tenantID, "error", err)
	}
}

// awaitEvicted waits, no longer than b's seal drain timeout, until h, a home
// the pool is closing, is released: its engine writes under b's key until
// then.
func awaitEvicted(h *LocalTenantHome, b *seal.StorageBarrier) error {
	timer := time.NewTimer(max(sealDrainTimeout(b), 0))
	defer timer.Stop()
	select {
	case <-h.gone:
		return nil
	case <-timer.C:
		return &LocalTenantHomeError{TenantID: h.tenantID, Err: ErrLocalHomeDrainTimeout}
	}
}

// armSweepLocked starts the idle sweep unless it is armed. The caller holds
// l.mu.
func (l *LocalTenantHomes) armSweepLocked() {
	if l.backend == database.BackendMemory || l.closed || l.pool.sweep != nil {
		return
	}
	l.pool.sweep = time.AfterFunc(max(l.pool.idle/2, time.Millisecond), l.sweepIdle)
}

// sweepIdle closes every home idle for longer than the pool allows, tries
// the refused background opens again, and arms the next sweep while a home
// is open or an open waits.
func (l *LocalTenantHomes) sweepIdle() {
	l.mu.Lock()
	l.pool.sweep = nil
	if l.closed {
		l.mu.Unlock()
		return
	}
	cutoff := time.Now().Add(-l.pool.idle)
	var idle []*LocalTenantHome
	for _, h := range l.homes {
		if since, ok := h.idleSince(); ok && since.Before(cutoff) {
			idle = append(idle, h)
		}
	}
	for _, h := range idle {
		l.evictLocked(h)
	}
	waiting := l.pool.waiting
	l.pool.waiting = map[string]struct{}{}
	if len(l.homes) > 0 || len(waiting) > 0 {
		l.armSweepLocked()
	}
	l.mu.Unlock()
	for _, h := range idle {
		l.closeEvicted(h)
	}
	for id := range waiting {
		l.openInBackground(context.Background(), id)
	}
}

// retryOpen has the sweep open tenantID's home again after the limit refused
// its background open.
func (l *LocalTenantHomes) retryOpen(tenantID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.pool.waiting[tenantID] = struct{}{}
	l.armSweepLocked()
}

// idleSince reports since when h has been idle: no operation runs on it, no
// lease is held in it and nobody watches it. A home in use is not idle, and
// is never closed by the pool. The caller holds LocalTenantHomes.mu, so no
// operation starts before it detaches h.
func (h *LocalTenantHome) idleSince() (time.Time, bool) {
	h.gateMu.Lock()
	defer h.gateMu.Unlock()
	if h.memory || h.closing || h.inflight > 0 || h.lessor.Count() > 0 || h.hub.WatchCount() > 0 {
		return time.Time{}, false
	}
	return h.lastUsed, true
}
