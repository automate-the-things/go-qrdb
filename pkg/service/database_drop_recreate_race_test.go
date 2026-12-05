// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// dropRaceLogReclaimer runs race once, from the drop's log check: after the
// drop resolved its database and before it fences that database's placement.
type dropRaceLogReclaimer struct {
	race func()
}

func (r *dropRaceLogReclaimer) DropDatabaseLogs(context.Context, string, string, string) error {
	return nil
}

func (r *dropRaceLogReclaimer) CheckCreateDatabaseLogs(context.Context, string, string) error {
	return nil
}

func (r *dropRaceLogReclaimer) CheckDropDatabaseLogs(context.Context, string, string) error {
	if race := r.race; race != nil {
		r.race = nil
		race()
	}
	return nil
}

// TestDropForTenant_StaleDropLeavesTheRecreatedDatabase: a drop that resolved
// database A, paused, and resumed after another request dropped A and created
// the name again as B is refused as superseded. B, its catalog record and its
// live placement are left alone: the stale drop fenced no placement of B's,
// so it must not delete B either.
func TestDropForTenant_StaleDropLeavesTheRecreatedDatabase(t *testing.T) {
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
	svc, store, _ := newFlakyPlacementDatabaseService(t, raftTenant(t), f, healthyNodes("n1"))
	ds, ok := svc.(*DatabaseService)
	if !ok {
		t.Fatalf("newFlakyPlacementDatabaseService returned %T, want *DatabaseService", svc)
	}
	ctx := tenant.WithTenantID(context.Background(), "rt")

	cfg := testDBConfig("orders")
	cfg.Replicas = 1
	if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant A: %v", err)
	}
	a, err := store.GetByName(ctx, "rt", "orders")
	if err != nil {
		t.Fatalf("GetByName A: %v", err)
	}

	reclaimer := &dropRaceLogReclaimer{}
	ds.SetLogReclaimer(reclaimer)
	var bID string
	reclaimer.race = func() {
		if err := svc.DropForTenant(ctx, "orders"); err != nil {
			t.Fatalf("racing drop of A: %v", err)
		}
		recfg := testDBConfig("orders")
		recfg.Replicas = 1
		if _, err := svc.CreateForTenant(ctx, recfg); err != nil {
			t.Fatalf("re-create as B: %v", err)
		}
		b, err := store.GetByName(ctx, "rt", "orders")
		if err != nil {
			t.Fatalf("GetByName B: %v", err)
		}
		bID = b.DatabaseID
	}

	err = svc.DropForTenant(ctx, "orders")
	var superseded *database.DropSupersededError
	if !errors.As(err, &superseded) {
		t.Fatalf("stale drop of A = %v, want *database.DropSupersededError", err)
	}
	if bID == "" || bID == a.DatabaseID {
		t.Fatalf("re-created id %q, want a new database id other than A's %q", bID, a.DatabaseID)
	}

	db, err := ds.manager.GetForTenant(ctx, "orders")
	if err != nil {
		t.Fatalf("B after the stale drop: %v", err)
	}
	if db.Info().ID != bID {
		t.Fatalf("orders resolves to %q after the stale drop, want B %q", db.Info().ID, bID)
	}
	p, err := store.Get(ctx, "rt", bID)
	if err != nil {
		t.Fatalf("B's placement after the stale drop: %v", err)
	}
	if p.Dropping {
		t.Fatal("B's placement is fenced by the stale drop of A")
	}
}
