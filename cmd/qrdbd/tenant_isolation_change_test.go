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
	"errors"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// isolationChangeNote is the entity the isolation-change test saves.
type isolationChangeNote struct {
	ID   uint64 `json:"id"`
	Text string `json:"text"`
}

func (n *isolationChangeNote) EntityID() uint64      { return n.ID }
func (n *isolationChangeNote) SetEntityID(id uint64) { n.ID = id }

// The daemon's server asks the tenant's own store before an isolation change:
// a tenant that holds nothing but the records of a DAO is refused, and one
// that holds none is changed.
func TestTenantServerOptions_IsolationChangeSeesDAORecords(t *testing.T) {
	ctx := context.Background()
	ledger := homedTenant{
		name: "barrier", id: "ledger", isolation: tenant.IsolationBarrier,
		floor: tenant.ClusterIsolationPolicyOperatorAccess,
	}
	for _, tc := range []struct {
		name    string
		records uint64
		want    error
	}{
		{name: "a DAO's records refuse the change", records: 1, want: tenant.ErrTenantHasData},
		{name: "a DAO without records does not", records: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHomeFixture(t, ledger)
			kv := newMockKVStore(f.system)
			reg := server.NewDatabaseServiceRegistry(lifecycle.SystemDatabase)
			reg.Register(lifecycle.SystemDatabase, &server.DatabaseServices{Name: lifecycle.SystemDatabase, KV: kv})
			server.New(&qrdbconfig.Config{}, kv, nil, append(
				tenantServerOptions(f.mgmt.tenantSvc, f.mgmt.storeResolver),
				server.WithDatabaseServiceRegistry(reg))...)

			notes, err := tenant.OpenDAO(ctx, f.mgmt.storeResolver, f.tenantID, "note",
				func() *isolationChangeNote { return &isolationChangeNote{} })
			if err != nil {
				t.Fatalf("OpenDAO: %v", err)
			}
			for id := uint64(1); id <= tc.records; id++ {
				if err := notes.Save(ctx, &isolationChangeNote{ID: id, Text: "kept"}); err != nil {
					t.Fatalf("Save: %v", err)
				}
			}

			_, err = f.mgmt.tenantSvc.UpdateTenant(ctx, f.tenantID,
				tenant.TenantPatch{IsolationType: tenant.IsolationPrefix})
			if !errors.Is(err, tc.want) {
				t.Fatalf("UpdateTenant = %v, want %v", err, tc.want)
			}
		})
	}
}
