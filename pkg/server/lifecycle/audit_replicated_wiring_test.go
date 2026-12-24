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

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildServices_ReplicatedAuditAlwaysWired asserts every BuildServices
// composition -- even the minimal, seal-disabled embedded-GUI shape -- gets
// a non-nil ReplicatedAudit sink: it degrades gracefully (not entitled)
// before a Tenant servicer exists rather than being omitted outright.
func TestBuildServices_ReplicatedAuditAlwaysWired(t *testing.T) {
	host := newLocalHost()
	defer func() { _ = host.Close() }()

	hub := watch.NewHub()
	defer hub.Close()

	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:     host,
		WatchHub: hub,
		DataDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(context.Background()) }()

	if node.ReplicatedAudit == nil {
		t.Fatal("ReplicatedAudit is nil")
	}

	// With no Tenant servicer wired (seal disabled), every tenant degrades
	// to "not entitled": Query answers Total: -1, never an error.
	page, err := node.ReplicatedAudit.Query(context.Background(), audit.Filter{TenantID: "acme"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if page.Total != -1 {
		t.Fatalf("Total = %d, want -1 (not entitled)", page.Total)
	}
}
