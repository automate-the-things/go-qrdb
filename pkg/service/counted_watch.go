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

package service

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// countedWatch marks every watch it opens with watch.CountedContext, so the
// watch holds a slot of watch.max_watchers on the hub that serves it.
type countedWatch struct {
	WatchServicer
}

// NewCountedWatch wraps svc so every watch opened through it counts against
// watch.max_watchers. A transport wraps the WatchServicer it serves clients
// with; the node's own watchers (tenant lifecycle, placement, admin records)
// reach the hub unwrapped, so a full cap refuses clients and never starves
// the node. A nil svc stays nil, so "watch not configured" is preserved.
func NewCountedWatch(svc WatchServicer) WatchServicer {
	if svc == nil {
		return nil
	}
	return &countedWatch{WatchServicer: svc}
}

func (c *countedWatch) Watch(ctx context.Context, key string, opts ...watch.WatchOption) (watch.Watcher, error) {
	return c.WatchServicer.Watch(watch.CountedContext(ctx), key, opts...)
}

func (c *countedWatch) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	return c.WatchServicer.WatchPrefix(watch.CountedContext(ctx), prefix, opts...)
}

func (c *countedWatch) WatchEntity(ctx context.Context, req *WatchEntityRequest) (<-chan WatchEntityEvent, error) {
	return c.WatchServicer.WatchEntity(watch.CountedContext(ctx), req)
}

func (c *countedWatch) WatchEntityType(ctx context.Context, req *WatchEntityTypeRequest) (<-chan WatchEntityEvent, error) {
	return c.WatchServicer.WatchEntityType(watch.CountedContext(ctx), req)
}
