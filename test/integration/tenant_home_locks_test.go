//go:build integration

// Copyright (c) 2025 Jeremy Hahn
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

package integration_test

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var homeLockPermissions = []string{
	"locks:acquire", "locks:release", "locks:extend", "locks:status", "locks:list",
	"lease:grant", "lease:revoke", "lease:keepalive", "lease:ttl", "lease:list",
}

var leaseIDLine = regexp.MustCompile(`(?m)^ID:\s+(\d+)`)

// TestTenantHome_LocksLeasesSequencesResidue_PerProtocol_StandaloneAndRaft:
// a barrier tenant's locks and leases, taken through the qrdb CLI over every
// transport of a real qrdbd, are served from the tenant's own home in both
// modes. Neither the system admin nor another tenant sees them over the same
// transport. A residue scan of the system shard after a tenant took locks,
// leases and sequences finds none of them.
func TestTenantHome_LocksLeasesSequencesResidue_PerProtocol_StandaloneAndRaft(t *testing.T) {
	modes := map[string]func(t *testing.T) *multiProtoNode{
		"raft": func(t *testing.T) *multiProtoNode { return startTenantEntitlementNode(t) },
		"standalone": func(t *testing.T) *multiProtoNode {
			// A standalone node registers its configured pool through the
			// CLI before it creates barrier tenants on it.
			node := startStandaloneModeNode(t, "pebble")
			createVolumePoolCLI(t, node.cli, node.cliArgsFor(multiProtocols[0]), "harness")
			return node
		},
	}
	for mode, start := range modes {
		mode, start := mode, start
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			node := start(t)
			for _, proto := range multiProtocols {
				proto := proto
				t.Run(proto.name, func(t *testing.T) {
					testHomeLocksOverProtocol(t, node, proto)
				})
			}
		})
	}

	t.Run("residue", func(t *testing.T) {
		for _, mode := range homeModes() {
			mode := mode
			t.Run(mode.name, func(t *testing.T) {
				n, cfg := openResidueNode(t, mode)
				var written []tenantData
				for _, id := range []string{"lockres-acme", "lockres-beta"} {
					onboardHomeTenant(t, n, id, tenant.IsolationBarrier)
					db := strings.TrimPrefix(id, "lockres-") + "db"
					createTenantDB(t, n, id, db)
					marker := "lockres" + strings.TrimPrefix(id, "lockres-") + db
					takeTenantCoordination(t, n.Server().ServiceRegistry(), id, db, marker)
					written = append(written, tenantData{tenantID: id, db: db, marker: marker})
				}
				requireNoResidue(t, n, residueDirs(cfg), written...)
			})
		}
	})
}

func testHomeLocksOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	suffix := fmt.Sprintf("%s-%d", proto.name, time.Now().UnixNano())
	owner := "hlock-" + suffix
	other := "hlockb-" + suffix
	lockKey := "jobs/" + owner

	createTenant(t, node, proto, owner, "Home Locks Owner", "barrier", true)
	createTenant(t, node, proto, other, "Home Locks Other", "barrier", true)
	cert, key := provisionTenantIdentity(t, node, owner, "lock-holder", homeLockPermissions)
	conn := tenantCLIArgsForProto(node, proto, cert, key)
	otherCert, otherKey := provisionTenantIdentity(t, node, other, "lock-holder", homeLockPermissions)
	otherConn := tenantCLIArgsForProto(node, proto, otherCert, otherKey)

	out, err := runQRDBRetryingUnavailable(t, node.cli, conn, "lock", "trylock", lockKey, "--ttl", "120", "--holder", "h-"+owner)
	if err != nil || !strings.Contains(out, lockKey) {
		t.Fatalf("[%s] tenant lock trylock = %q (err=%v), want the lock", proto.name, out, err)
	}
	if out, err := runQRDB(t, node.cli, conn, "lock", "status", lockKey); err != nil || !strings.Contains(out, "h-"+owner) {
		t.Fatalf("[%s] tenant lock status = %q (err=%v), want its holder", proto.name, out, err)
	}
	if out, err := runQRDB(t, node.cli, conn, "lock", "list"); err != nil || !strings.Contains(out, lockKey) {
		t.Fatalf("[%s] tenant lock list = %q (err=%v), want its lock", proto.name, out, err)
	}

	out, err = runQRDB(t, node.cli, conn, "lease", "grant", "--ttl", "120")
	m := leaseIDLine.FindStringSubmatch(out)
	if err != nil || m == nil {
		t.Fatalf("[%s] tenant lease grant = %q (err=%v), want a lease ID", proto.name, out, err)
	}
	if out, err := runQRDB(t, node.cli, conn, "lease", "ttl", m[1]); err != nil || !strings.Contains(out, "ID:") {
		t.Fatalf("[%s] tenant lease ttl %s = %q (err=%v), want the lease", proto.name, m[1], out, err)
	}

	// The lock lives in the owner's home: neither the system admin nor the
	// other tenant, over the same transport, sees it or is blocked by it.
	for who, c := range map[string][]string{"system admin": node.cliArgsFor(proto), "other tenant": otherConn} {
		if out, err := runQRDB(t, node.cli, c, "lock", "status", lockKey); err != nil || !strings.Contains(out, "not locked") {
			t.Fatalf("[%s] %s lock status %s = %q (err=%v), want not locked", proto.name, who, lockKey, out, err)
		}
		if out, err := runQRDB(t, node.cli, c, "lock", "list"); err != nil || strings.Contains(out, lockKey) {
			t.Fatalf("[%s] %s lock list = %q (err=%v), want no lock of %s", proto.name, who, out, err, owner)
		}
	}
	// The other tenant takes the same key in its own home.
	if out, err := runQRDB(t, node.cli, otherConn, "lock", "trylock", lockKey, "--ttl", "120", "--holder", "h-"+other); err != nil || !strings.Contains(out, lockKey) {
		t.Fatalf("[%s] other tenant lock trylock %s = %q (err=%v), want its own lock", proto.name, lockKey, out, err)
	}
	if out, err := runQRDB(t, node.cli, conn, "lock", "status", lockKey); err != nil || !strings.Contains(out, "h-"+owner) {
		t.Fatalf("[%s] owner lock status after the other tenant's lock = %q (err=%v), want its own holder", proto.name, out, err)
	}
}

// takeTenantCoordination takes a lock, a lease with a key bound to it, and a
// sequence for the tenant's database through the node's registry, the path
// every transport resolves them by.
func takeTenantCoordination(t *testing.T, reg service.Registry, tenantID, db, marker string) {
	t.Helper()
	ctx := tenant.WithDatabase(tenant.WithTenantID(context.Background(), tenantID), db)

	locks, err := reg.LockService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s LockService: %v", tenantID, db, err)
	}
	if _, err := locks.TryLock(ctx, marker+"-lock", marker+"-holder", time.Minute, false); err != nil {
		t.Fatalf("%s/%s trylock: %v", tenantID, db, err)
	}
	if st, err := locks.Status(ctx, marker+"-lock"); err != nil || st == nil {
		t.Fatalf("%s/%s lock status = %+v, %v; want the lock", tenantID, db, st, err)
	}

	leases, err := reg.LeaseService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s LeaseService: %v", tenantID, db, err)
	}
	l, err := leases.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("%s/%s lease grant: %v", tenantID, db, err)
	}
	mvcc, err := reg.MVCCService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s MVCCService: %v", tenantID, db, err)
	}
	if _, err := mvcc.PutWithLease(ctx, marker+"-leased", []byte(marker+"-value"), l.ID); err != nil {
		t.Fatalf("%s/%s put with lease: %v", tenantID, db, err)
	}

	seqs, err := reg.SequenceService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s SequenceService: %v", tenantID, db, err)
	}
	if _, _, err := seqs.Allocate(ctx, db, marker+"-seq", 5); err != nil {
		t.Fatalf("%s/%s sequence allocate: %v", tenantID, db, err)
	}
	if v, err := seqs.Peek(ctx, db, marker+"-seq"); err != nil || v != 5 {
		t.Fatalf("%s/%s sequence peek = %d, %v; want 5", tenantID, db, v, err)
	}
}
