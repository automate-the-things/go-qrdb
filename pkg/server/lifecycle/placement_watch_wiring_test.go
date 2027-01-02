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

package lifecycle_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildServices_PlacementTableHasAChangeFeed: a node builds the
// placement table's change feed, so the replica-forwarding leader cache
// reacts to a placement change as the node applies it.
func TestBuildServices_PlacementTableHasAChangeFeed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host := newLocalHost()
	defer func() { _ = host.Close() }()
	hub := watch.NewHub()
	defer hub.Close()

	node, err := lifecycle.BuildServices(ctx, lifecycle.Infra{Host: host, WatchHub: hub, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(ctx) }()
	if node.PlacementStore == nil || node.PlacementChanges == nil {
		t.Fatal("no placement table, or no change feed for it")
	}
	if _, err := node.PlacementChanges.Watch(ctx); err != nil {
		t.Fatalf("PlacementChanges.Watch = %v; want the node's change feed", err)
	}
	if hub.WatchCount() != 1 {
		t.Fatalf("hub watchers = %d; want the placement watch on the node's hub", hub.WatchCount())
	}
}
