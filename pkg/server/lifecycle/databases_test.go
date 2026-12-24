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

package lifecycle

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// DatabaseServices projects every engine of the graph, named and on the given
// shard.
func TestNode_DatabaseServices(t *testing.T) {
	n := &Node{}
	got := n.DatabaseServices(SystemDatabase, 7)
	if got.Name != SystemDatabase || got.ShardID != 7 {
		t.Fatalf("DatabaseServices = %+v, want name %q on shard 7", got, SystemDatabase)
	}
}

// Each engine is the graph's own servicer, not a copy or a wrapper.
func TestNode_DatabaseServices_SharesTheGraph(t *testing.T) {
	kv := service.NewKVService(nil, 1)
	n := &Node{KV: kv}
	got := n.DatabaseServices("ledger", 0)
	if got.KV != kv || got.Name != "ledger" || got.ShardID != 0 {
		t.Fatalf("DatabaseServices = %+v, want the graph's KV under ledger", got)
	}
	if got.MVCC != nil || got.Vector != nil {
		t.Fatalf("an engine the graph does not have was projected: %+v", got)
	}
}

// TestSystemDatabase_IsTheAuditInstanceDatabase pins the audit instance,
// tenant/system/audit, to the database the node reserves as "system".
func TestSystemDatabase_IsTheAuditInstanceDatabase(t *testing.T) {
	if vlog.AuditDatabase != SystemDatabase {
		t.Fatalf("vlog.AuditDatabase = %q, want SystemDatabase %q", vlog.AuditDatabase, SystemDatabase)
	}
}
