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

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest"
)

// TestDatabaseUnsealGate_VetoesASealedRecord: the node unseal's database veto
// follows the cluster seal record of the database its barrier is keyed by,
// named by its tenant (the system tenant for an unowned database), so one
// tenant's sealed record never vetoes another tenant's database of the same
// name.
func TestDatabaseUnsealGate_VetoesASealedRecord(t *testing.T) {
	sealer := clustersealtest.New(true)
	gate := databaseUnsealGate(sealer)

	if gate("orders", "acme") || gate("orders", "beta") || gate("platform", "") {
		t.Fatal("a database with no sealed record was vetoed")
	}
	sealer.Put(clusterseal.Record{Barrier: clusterseal.DatabaseBarrier("acme", "orders"), Epoch: 1, Sealed: true})
	sealer.Put(clusterseal.Record{Barrier: clusterseal.DatabaseBarrier("system", "platform"), Epoch: 1, Sealed: true})
	if !gate("orders", "acme") {
		t.Fatal("a database whose record is sealed was not vetoed")
	}
	if gate("orders", "beta") {
		t.Fatal("another tenant's sealed record vetoed a database of the same name")
	}
	if !gate("platform", "") {
		t.Fatal("an unowned database's record, the system tenant's, was not consulted")
	}
}
