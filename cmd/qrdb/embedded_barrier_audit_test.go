//go:build qrdb_embedded && !integration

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

package main

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestInitEmbeddedBarrier_AuditsBootMigration: the credential core the
// desktop embedded boot builds records on the boot's audit trail, so the
// legacy migration BindStore runs once the replicated store exists is
// audited like the daemon's.
func TestInitEmbeddedBarrier_AuditsBootMigration(t *testing.T) {
	ctx := context.Background()
	trail := &mockAuditLogger{}
	b, _, cred, _, _, err := initEmbeddedBarrier(t.TempDir(), nil, trail, 0)
	if err != nil {
		t.Fatalf("initEmbeddedBarrier: %v", err)
	}
	// A pre-upgrade copy in the barrier's legacy layout.
	if err := b.Put(ctx, "credentials/db", []byte("legacy")); err != nil {
		t.Fatalf("write legacy credential: %v", err)
	}
	trail.emitted = nil

	if err := cred.BindStore(ctx, seal.NewMemoryBackend()); err != nil {
		t.Fatalf("BindStore: %v", err)
	}
	for _, ev := range trail.emitted {
		if ev.Action == "migrate" && ev.Resource == "credential:db" {
			return
		}
	}
	t.Fatalf("boot migration of credential:db not audited; trail got %+v", trail.emitted)
}
