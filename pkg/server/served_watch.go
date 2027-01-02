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

package server

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// servedWatchService ends every watch it opens on a catalogued database when
// that database stops serving. A watch is a stream: the registry refuses a
// sealed or dropped database when the watch opens, but a watch already open
// would otherwise keep delivering the database's events after a seal or a
// drop. It is the one place every transport's watch -- gRPC, Unix, QUIC,
// REST, MCP and the etcd listener -- resolves through.
type servedWatchService struct {
	inner service.WatchServicer
	db    *database.Database
	// refusal is the error a watch ended by the database ends with.
	refusal func() error
}

var _ service.WatchServicer = (*servedWatchService)(nil)

// newServedWatchService wraps inner for db, the catalogued database it serves.
func newServedWatchService(inner service.WatchServicer, db *database.Database, refusal func() error) *servedWatchService {
	return &servedWatchService{inner: inner, db: db, refusal: refusal}
}

// Watch opens a watch on key that ends when the database stops serving.
func (s *servedWatchService) Watch(ctx context.Context, key string, opts ...watch.WatchOption) (watch.Watcher, error) {
	w, err := s.inner.Watch(ctx, key, opts...)
	if err != nil {
		return nil, err
	}
	return watch.NewGuarded(w, s.db.Unserved(), s.refusal), nil
}

// WatchPrefix opens a watch on prefix that ends when the database stops
// serving.
func (s *servedWatchService) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	w, err := s.inner.WatchPrefix(ctx, prefix, opts...)
	if err != nil {
		return nil, err
	}
	return watch.NewGuarded(w, s.db.Unserved(), s.refusal), nil
}

// WatchEntity opens an entity watch whose channel closes when the database
// stops serving.
func (s *servedWatchService) WatchEntity(ctx context.Context, req *service.WatchEntityRequest) (<-chan service.WatchEntityEvent, error) {
	ctx, cancel := context.WithCancel(ctx)
	ch, err := s.inner.WatchEntity(ctx, req)
	if err != nil {
		cancel()
		return nil, err
	}
	return servedEntityEvents(ctx, ch, s.db.Unserved(), cancel), nil
}

// WatchEntityType opens an entity-type watch whose channel closes when the
// database stops serving.
func (s *servedWatchService) WatchEntityType(ctx context.Context, req *service.WatchEntityTypeRequest) (<-chan service.WatchEntityEvent, error) {
	ctx, cancel := context.WithCancel(ctx)
	ch, err := s.inner.WatchEntityType(ctx, req)
	if err != nil {
		cancel()
		return nil, err
	}
	return servedEntityEvents(ctx, ch, s.db.Unserved(), cancel), nil
}

// servedEntityEvents forwards in until it closes, unserved fires or ctx ends,
// also while a send waits for the consumer; then it cancels the inner watch
// and closes the returned channel.
func servedEntityEvents(ctx context.Context, in <-chan service.WatchEntityEvent, unserved <-chan struct{}, cancel context.CancelFunc) <-chan service.WatchEntityEvent {
	out := make(chan service.WatchEntityEvent)
	go func() {
		defer close(out)
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				return
			case <-unserved:
				return
			case ev, ok := <-in:
				if !ok {
					return
				}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				case <-unserved:
					return
				}
			}
		}
	}()
	return out
}
