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
	"log/slog"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// catalogWatchBackoff is the first wait before re-establishing a closed
// catalog watch; each failed attempt doubles it, up to catalogWatchBackoffCap.
var (
	catalogWatchBackoff    = 2 * time.Second
	catalogWatchBackoffCap = time.Minute
)

// catalogFollowTimeout bounds one follow the catalog watch runs, each on its
// own context: one catalog read that never answered must not stall the watch.
var catalogFollowTimeout = 30 * time.Second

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
	return watchDatabaseCatalog(ctx, &n.work, n.Watch, n.dbManager, slog.Default())
}

// watchDatabaseCatalog opens the watch on the catalog records and supervises
// it as a piece of work, until ctx ends or work stops. Once work has stopped
// it supervises nothing: the watch it opened is closed again.
func watchDatabaseCatalog(ctx context.Context, work *nodeWork, ws prefixWatcher, f catalogFollower, logger *slog.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	stopWithNode := context.AfterFunc(work.context(), cancel)
	w, err := ws.WatchPrefix(ctx, database.CatalogKeyPrefix)
	if err != nil {
		stopWithNode()
		cancel()
		return &CatalogWatchError{Err: err}
	}
	if !work.start(func(context.Context) {
		defer cancel()
		defer stopWithNode()
		superviseCatalogWatch(ctx, ws, f, w, logger)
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
func superviseCatalogWatch(ctx context.Context, ws prefixWatcher, f catalogFollower, w watch.Watcher, logger *slog.Logger) {
	for {
		followUnwatched(ctx, f, logger)
		consumeCatalogRecords(ctx, w, f, logger)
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
// queue on the watch meanwhile.
func followUnwatched(ctx context.Context, f catalogFollower, logger *slog.Logger) {
	fctx, cancel := context.WithTimeout(ctx, catalogFollowTimeout)
	defer cancel()
	if err := f.FollowCatalog(fctx); err != nil {
		logger.Warn("lifecycle: database catalog pass before the catalog watch's first event failed; an access to a database still follows its record",
			slog.Any("error", err))
	}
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
// other key.
func catalogRecordName(key string) (tenantID, name string, ok bool) {
	rest, found := strings.CutPrefix(key, database.CatalogKeyPrefix)
	if !found {
		return "", "", false
	}
	tenantID, name, found = strings.Cut(rest, "/")
	if !found || tenantID == "" || name == "" {
		return "", "", false
	}
	return tenantID, name, true
}

// consumeCatalogRecords hands every record change w delivers to
// f.FollowCatalogRecord, until ctx ends or w's channel closes. A follow that
// fails is logged and left to the next access or pass.
func consumeCatalogRecords(ctx context.Context, w watch.Watcher, f catalogFollower, logger *slog.Logger) {
	defer func() { _ = w.Close() }()
	for {
		select {
		case <-ctx.Done():
			return
		case resp, ok := <-w.Events():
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
				fctx, cancel := context.WithTimeout(ctx, catalogFollowTimeout)
				err := f.FollowCatalogRecord(fctx, tenantID, name)
				cancel()
				if err != nil {
					logger.Warn("lifecycle: database catalog change left to the next access",
						slog.String("tenant", tenantID), slog.String("name", name), slog.Any("error", err))
				}
			}
		}
	}
}
