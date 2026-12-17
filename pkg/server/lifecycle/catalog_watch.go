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
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// catalogWatchBackoff is the first wait before re-establishing a closed
// catalog watch; each failed attempt doubles it, up to catalogWatchBackoffCap.
var (
	catalogWatchBackoff    = 2 * time.Second
	catalogWatchBackoffCap = time.Minute
)

// catalogFollowTimeout bounds one record follow the catalog watch runs, each
// on its own context: one catalog read that never answered must not stall the
// watch. A full pass is not bounded as a whole: FollowCatalog bounds the
// catalog read and each tenant's follow on clocks of their own, so a pass
// over many tenants is not cut short before its last tenant.
const catalogFollowTimeout = 30 * time.Second

// catalogFollower is the database manager as the catalog watch drives it: one
// record on demand, and every record after a gap in the watch.
type catalogFollower interface {
	FollowCatalogRecord(ctx context.Context, tenantID, name string) error
	FollowCatalog(ctx context.Context) error
}

// CatalogWatchError is returned when the watch on the database catalog
// cannot be opened.
type CatalogWatchError struct {
	Err error
}

// Error returns a human-readable description.
func (e *CatalogWatchError) Error() string {
	return "lifecycle: watch database catalog: " + e.Err.Error()
}

// Unwrap returns the watch service's error.
func (e *CatalogWatchError) Unwrap() error { return e.Err }

// StartCatalogWatch makes this node follow a change to a database's catalog
// record as the change is applied here, instead of at the next access to the
// database (go-qrdb#2068): a setting updated through another node -- the
// database's etcd listener above all -- takes effect on this node as it
// commits. Every write and delete of a record is handed to the manager's
// FollowCatalogRecord. Once the watch is registered a full pass
// (FollowCatalog) runs, which covers a change before it; a watch that closes
// while ctx is live is re-established, backing off, and followed by another
// pass, which covers a change the gap hid.
//
// The watch is on the node's watch service, which sees the system store's
// applies: the records of the system tenant and of every shared tenant. An
// isolated tenant's records live in its home store, whose applies reach only
// the home's own watch hub; the full pass follows those tenants (see
// database.Manager.FollowCatalog), and an access still revalidates them.
//
// Runs until ctx is canceled or n stops. Call it once per node, with the
// node's long-lived background context, after StartNodeWatchers and after
// boot has opened the databases it opens itself (qrdbd's provisioning): the
// watch's first pass opens every recorded database, and boot's own open of
// one must not have to share it with that pass. The manager serializes the
// two either way (a later opener waits for the earlier and returns its
// database), so the order is what boot expects, not what keeps it correct.
// The watch is n's own work (nodeWork), so Stop cancels it and waits
// for it before closing the storage a follow reads through. A node without a
// watch service or a database manager starts nothing.
func StartCatalogWatch(ctx context.Context, n *Node) error {
	if n == nil || n.Watch == nil || n.dbManager == nil {
		return nil
	}
	sources := []catalogResyncSource{snapshotRecoveredSource}
	if n.tenantUnsealed != nil {
		sources = append(sources, tenantUnsealedSource(n.tenantUnsealed))
	}
	return watchDatabaseCatalog(ctx, &n.work, n.Watch, n.dbManager, slog.Default(), sources...)
}

// snapshotRecoveredSource asks for a pass after every snapshot installed into
// a store of this process: the install replaced records without a watch
// event for any of them.
func snapshotRecoveredSource(poke func()) func() {
	return store.OnSnapshotRecovered(poke)
}

// tenantUnsealNotifier is the barrier registry as the catalog watch uses it.
// *seal.BarrierRegistry implements it.
type tenantUnsealNotifier interface {
	OnTenantUnsealed(fn func(ctx context.Context, tenantID string))
}

// tenantUnsealedSource asks for a pass each time a tenant barrier unseals:
// an isolated tenant's home, and the catalog records in it, become readable
// on this node then. The registry keeps its observers for good, so the one
// registered here goes quiet once stopped.
func tenantUnsealedSource(r tenantUnsealNotifier) catalogResyncSource {
	return func(poke func()) func() {
		var stopped atomic.Bool
		r.OnTenantUnsealed(func(context.Context, string) {
			if !stopped.Load() {
				poke()
			}
		})
		return func() { stopped.Store(true) }
	}
}

// catalogResyncSource subscribes poke to an event after which the catalog
// may hold changes no watch event delivered -- a snapshot installed into the
// system store, an isolated tenant's home store becoming available -- and
// returns a function that unsubscribes it (nil when there is none). poke
// never blocks: it asks the catalog watch for one full pass.
type catalogResyncSource func(poke func()) (stop func())

// watchDatabaseCatalog opens the watch on the catalog records and supervises
// it as a piece of work, until ctx ends or work stops. Once work has stopped
// it supervises nothing: the watch it opened is closed again. Each of sources
// is subscribed while the watch runs; a signal from one runs a full pass.
func watchDatabaseCatalog(ctx context.Context, work *nodeWork, ws prefixWatcher, f catalogFollower, logger *slog.Logger, sources ...catalogResyncSource) error {
	ctx, cancel := context.WithCancel(ctx)
	stopWithNode := context.AfterFunc(work.context(), cancel)
	w, err := ws.WatchPrefix(ctx, database.CatalogKeyPrefix)
	if err != nil {
		stopWithNode()
		cancel()
		return &CatalogWatchError{Err: err}
	}
	resync := make(chan struct{}, 1)
	poke := func() {
		select {
		case resync <- struct{}{}:
		default:
		}
	}
	if !work.start(func(context.Context) {
		defer cancel()
		defer stopWithNode()
		stops := make([]func(), 0, len(sources))
		defer func() {
			for i := len(stops) - 1; i >= 0; i-- {
				stops[i]()
			}
		}()
		for _, source := range sources {
			if stop := source(poke); stop != nil {
				stops = append(stops, stop)
			}
		}
		superviseCatalogWatch(ctx, ws, f, w, resync, logger)
	}) {
		stopWithNode()
		cancel()
		_ = w.Close()
	}
	return nil
}

// superviseCatalogWatch consumes w until ctx ends, re-establishing it
// whenever it closes first. Each watch, the first included, is preceded by a
// full pass (followUnwatched).
func superviseCatalogWatch(ctx context.Context, ws prefixWatcher, f catalogFollower, w watch.Watcher, resync <-chan struct{}, logger *slog.Logger) {
	for {
		passed := followUnwatched(ctx, f, logger)
		consumeCatalogRecords(ctx, w, f, resync, !passed, logger)
		if ctx.Err() != nil {
			return
		}
		logger.Warn("lifecycle: database catalog watch closed; re-establishing")
		next, ok := reestablishCatalogWatch(ctx, ws, logger)
		if !ok {
			return
		}
		w = next
	}
}

// followUnwatched runs one full catalog pass once a watch is registered: no
// event delivers a change applied before that. Changes after registration
// queue on the watch meanwhile. It reports whether the pass succeeded; one
// that failed is logged, and retried by consumeCatalogRecords.
func followUnwatched(ctx context.Context, f catalogFollower, logger *slog.Logger) bool {
	if err := f.FollowCatalog(ctx); err != nil {
		logger.Warn("lifecycle: database catalog pass failed; it is retried, and an access to a database still follows its record",
			slog.Any("error", err))
		return false
	}
	return true
}

// reestablishCatalogWatch retries the watch, backing off, until it opens or
// ctx ends; ok is false only when ctx ended.
func reestablishCatalogWatch(ctx context.Context, ws prefixWatcher, logger *slog.Logger) (watch.Watcher, bool) {
	backoff := catalogWatchBackoff
	for {
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, false
		case <-timer.C:
		}
		w, err := ws.WatchPrefix(ctx, database.CatalogKeyPrefix)
		if err == nil {
			return w, true
		}
		if ctx.Err() != nil {
			return nil, false
		}
		logger.Warn("lifecycle: re-establishing the database catalog watch failed; will retry",
			slog.Any("error", err), slog.Duration("backoff", backoff))
		if backoff *= 2; backoff > catalogWatchBackoffCap {
			backoff = catalogWatchBackoffCap
		}
	}
}

// catalogRecordName splits a catalog record key, CatalogKeyPrefix + <tenant>
// + "/" + <name>, into its tenant and database name; ok is false for any
// other key, and for a name holding a "/" or ".." (the manager validates the
// name in full before it acts on it).
func catalogRecordName(key string) (tenantID, name string, ok bool) {
	rest, found := strings.CutPrefix(key, database.CatalogKeyPrefix)
	if !found {
		return "", "", false
	}
	tenantID, name, found = strings.Cut(rest, "/")
	if !found || tenantID == "" || name == "" || strings.Contains(name, "/") ||
		strings.Contains(name, "..") || tenantID == ".." || tenantID == "." {
		return "", "", false
	}
	return tenantID, name, true
}

// consumeCatalogRecords hands every record change w delivers to
// f.FollowCatalogRecord, until ctx ends or w's channel closes. A follow that
// fails is retried, backing off from catalogWatchBackoff to
// catalogWatchBackoffCap, until it succeeds or a later change to the record
// supersedes it; a record the manager refuses (*InvalidCatalogRecordError) is
// not retried. Every signal on resync runs a full pass, and a pass that fails
// -- passFailed says the one before w did -- is retried the same way.
func consumeCatalogRecords(ctx context.Context, w watch.Watcher, f catalogFollower, resync <-chan struct{}, passFailed bool, logger *slog.Logger) {
	defer func() { _ = w.Close() }()
	r := newCatalogRetries()
	if passFailed {
		r.failPass(time.Now())
	}
	for {
		var due <-chan time.Time
		var timer *time.Timer
		if next, ok := r.next(); ok {
			timer = time.NewTimer(time.Until(next))
			due = timer.C
		}
		select {
		case <-ctx.Done():
			stopTimer(timer)
			return
		case resp, ok := <-w.Events():
			stopTimer(timer)
			if !ok {
				return
			}
			for _, ev := range resp.Events {
				if ev == nil || ev.Kv == nil {
					continue
				}
				tenantID, name, ok := catalogRecordName(string(ev.Kv.Key))
				if !ok {
					continue
				}
				// A later change supersedes a retry of the record: this
				// follow reads the record as it is now.
				followCatalogRecord(ctx, f, r, tenantID, name, logger)
			}
		case <-resync:
			stopTimer(timer)
			// A snapshot install or a tenant home that became available
			// changed records no event delivered: a full pass covers them.
			if followUnwatched(ctx, f, logger) {
				r.passDone()
			} else {
				r.failPass(time.Now())
			}
		case <-due:
			retryCatalogFollows(ctx, f, r, logger)
		}
	}
}

// followCatalogRecord follows one record, keeping it for a retry when the
// follow fails with anything but a refusal of the record itself.
func followCatalogRecord(ctx context.Context, f catalogFollower, r *catalogRetries, tenantID, name string, logger *slog.Logger) {
	fctx, cancel := context.WithTimeout(ctx, catalogFollowTimeout)
	err := f.FollowCatalogRecord(fctx, tenantID, name)
	cancel()
	if err == nil {
		r.recordDone(tenantID, name)
		return
	}
	var invalid *database.InvalidCatalogRecordError
	if errors.As(err, &invalid) {
		r.recordDone(tenantID, name)
		logger.Warn("lifecycle: database catalog record refused; nothing is opened or released for it",
			slog.String("tenant", tenantID), slog.String("name", name), slog.Any("error", err))
		return
	}
	backoff := r.failRecord(tenantID, name, time.Now())
	logger.Warn("lifecycle: database catalog change not followed; will retry",
		slog.String("tenant", tenantID), slog.String("name", name), slog.Any("error", err),
		slog.Duration("backoff", backoff))
}

// retryCatalogFollows runs every retry r holds that is due: the pass, then
// each record.
func retryCatalogFollows(ctx context.Context, f catalogFollower, r *catalogRetries, logger *slog.Logger) {
	now := time.Now()
	if r.passDue(now) {
		if followUnwatched(ctx, f, logger) {
			r.passDone()
		} else {
			r.failPass(now)
		}
	}
	for _, k := range r.dueRecords(now) {
		if ctx.Err() != nil {
			return
		}
		followCatalogRecord(ctx, f, r, k.tenant, k.name, logger)
	}
}

// stopTimer stops t, if any.
func stopTimer(t *time.Timer) {
	if t != nil {
		t.Stop()
	}
}

// catalogRecordKey names one catalog record: a tenant's database.
type catalogRecordKey struct {
	tenant, name string
}

// catalogRetry is one follow waiting for its retry: when it is due and the
// backoff it waited.
type catalogRetry struct {
	due     time.Time
	backoff time.Duration
}

// catalogRetries holds the follows consumeCatalogRecords retries: each
// record whose follow failed, and the full pass when it failed.
type catalogRetries struct {
	records map[catalogRecordKey]catalogRetry
	pass    *catalogRetry
}

// newCatalogRetries returns an empty set of retries.
func newCatalogRetries() *catalogRetries {
	return &catalogRetries{records: make(map[catalogRecordKey]catalogRetry)}
}

// nextBackoff doubles prev, up to catalogWatchBackoffCap; a zero prev starts
// at catalogWatchBackoff.
func nextBackoff(prev time.Duration) time.Duration {
	if prev <= 0 {
		return catalogWatchBackoff
	}
	if next := prev * 2; next < catalogWatchBackoffCap {
		return next
	}
	return catalogWatchBackoffCap
}

// failRecord schedules a retry of the record's follow and returns its
// backoff.
func (r *catalogRetries) failRecord(tenantID, name string, now time.Time) time.Duration {
	k := catalogRecordKey{tenant: tenantID, name: name}
	backoff := nextBackoff(r.records[k].backoff)
	r.records[k] = catalogRetry{due: now.Add(backoff), backoff: backoff}
	return backoff
}

// recordDone drops any retry of the record.
func (r *catalogRetries) recordDone(tenantID, name string) {
	delete(r.records, catalogRecordKey{tenant: tenantID, name: name})
}

// failPass schedules a retry of the full pass.
func (r *catalogRetries) failPass(now time.Time) {
	var prev time.Duration
	if r.pass != nil {
		prev = r.pass.backoff
	}
	backoff := nextBackoff(prev)
	r.pass = &catalogRetry{due: now.Add(backoff), backoff: backoff}
}

// passDone drops a retry of the full pass.
func (r *catalogRetries) passDone() { r.pass = nil }

// passDue reports whether the full pass's retry is due at now.
func (r *catalogRetries) passDue(now time.Time) bool {
	return r.pass != nil && !r.pass.due.After(now)
}

// dueRecords returns the records whose retry is due at now.
func (r *catalogRetries) dueRecords(now time.Time) []catalogRecordKey {
	var out []catalogRecordKey
	for k, retry := range r.records {
		if !retry.due.After(now) {
			out = append(out, k)
		}
	}
	return out
}

// next returns when the earliest retry is due; ok is false when none waits.
func (r *catalogRetries) next() (time.Time, bool) {
	var next time.Time
	ok := false
	if r.pass != nil {
		next, ok = r.pass.due, true
	}
	for _, retry := range r.records {
		if !ok || retry.due.Before(next) {
			next, ok = retry.due, true
		}
	}
	return next, ok
}
