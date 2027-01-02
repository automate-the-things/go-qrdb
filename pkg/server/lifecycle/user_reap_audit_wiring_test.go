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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// countAction counts the events the ring holds with the given action.
func countAction(ring *audit.RingBuffer, action string) int {
	n := 0
	for _, ev := range ring.Snapshot() {
		if ev.Action == action {
			n++
		}
	}
	return n
}

// The SDK path hands the node's audit logger to the user stores it builds,
// so the pending-user reaper running over the SDK-built user service audits
// each reap (pending_reaped) instead of deleting the account silently.
func TestBuildServices_PendingReapIsAudited(t *testing.T) {
	host := newLocalHost()
	defer func() { _ = host.Close() }()

	hub := watch.NewHub()
	defer hub.Close()

	al := audit.NewRingBuffer(64)
	ctx := context.Background()
	node, err := lifecycle.BuildServices(ctx, lifecycle.Infra{
		Host:        host,
		WatchHub:    hub,
		DataDir:     t.TempDir(),
		AuditLogger: al,
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(context.Background()) }()

	ctx = tenant.WithTenantID(ctx, "acme")
	u, err := node.User.CreateUser(ctx, &user.CreateUserRequest{
		Username:   "lapsed",
		Email:      "lapsed@example.com",
		TenantID:   "acme",
		Pending:    true,
		PendingTTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	later := time.Now().UTC().Add(time.Hour)
	r, err := user.NewPendingReaper(user.PendingReaperConfig{
		Users: node.User,
		Now:   func() time.Time { return later },
	})
	if err != nil {
		t.Fatalf("NewPendingReaper: %v", err)
	}
	if n, err := r.Sweep(ctx, "acme"); err != nil || n != 1 {
		t.Fatalf("Sweep = %d, %v; want 1, nil", n, err)
	}
	if _, err := node.User.GetUser(ctx, u.ID); err == nil {
		t.Fatal("expired pending account survived the sweep")
	}
	if got := countAction(al, user.AuditActionPendingReaped); got != 1 {
		t.Fatalf("%s audits = %d, want 1", user.AuditActionPendingReaped, got)
	}
}
