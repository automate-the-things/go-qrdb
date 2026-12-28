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

package servicetest

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The database service NewDatabaseService returns sets and reports a
// database's policy through the installed port.
func TestNewDatabaseService_InstallsThePort(t *testing.T) {
	mgr := databasetest.NewManager(slog.New(slog.DiscardHandler), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	svc := NewDatabaseService(t, mgr)
	ctx := tenant.WithTenantID(context.Background(), tenantid.System)
	if _, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "events", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	info, err := svc.UpdateCompactionForTenant(ctx, "events", &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 2})
	if err != nil || info.Compaction == nil || info.Compaction.RetainRevisions != 2 {
		t.Fatalf("UpdateCompactionForTenant = %+v, %v; want the policy", info, err)
	}
}

func TestCompactionPolicies_SetReadAndClear(t *testing.T) {
	p := NewCompactionPolicies()
	ctx := context.Background()
	if got, err := p.CompactionPolicy(ctx, "acme", "db"); got != nil || err != nil {
		t.Fatalf("unset policy = %+v, %v; want none", got, err)
	}
	if err := p.SetCompactionPolicy(ctx, "acme", "db", &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 3}); err != nil {
		t.Fatalf("SetCompactionPolicy: %v", err)
	}
	got, err := p.CompactionPolicy(ctx, "acme", "db")
	if err != nil || got == nil || got.RetainRevisions != 3 {
		t.Fatalf("CompactionPolicy = %+v, %v; want the revision policy", got, err)
	}
	if other, _ := p.CompactionPolicy(ctx, "globex", "db"); other != nil {
		t.Fatalf("another tenant's database read acme's policy: %+v", other)
	}
	for _, off := range []*compaction.Policy{{Mode: compaction.Off}, nil} {
		if err := p.SetCompactionPolicy(ctx, "acme", "db", &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 1}); err != nil {
			t.Fatalf("SetCompactionPolicy: %v", err)
		}
		if err := p.SetCompactionPolicy(ctx, "acme", "db", off); err != nil {
			t.Fatalf("SetCompactionPolicy(off): %v", err)
		}
		if got, _ := p.CompactionPolicy(ctx, "acme", "db"); got != nil {
			t.Fatalf("policy after %v = %+v; want none", off, got)
		}
	}
}

func TestCompactionPolicies_RefusesAnInvalidPolicy(t *testing.T) {
	p := NewCompactionPolicies()
	err := p.SetCompactionPolicy(context.Background(), "acme", "db", &compaction.Policy{Mode: compaction.Revision})
	var invalid *compaction.InvalidPolicyError
	if !errors.As(err, &invalid) {
		t.Fatalf("SetCompactionPolicy = %v; want *compaction.InvalidPolicyError", err)
	}
}
