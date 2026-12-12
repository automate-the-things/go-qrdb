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

//go:build !integration

package rest

// route_table_golden_test.go is the REST route-table guard of the SPEC row
// public-surface-stability: the fully wired server's chi routing tree (every
// method and route pattern) is written to a checked-in golden file, and the
// test fails when the registered table differs from it. Handler names are not
// recorded: most handlers are closures whose compiler names (registerRoutes.funcN)
// shift with any edit to the registration code, so they are not stable.

import (
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/volume/volumetest"
)

// routeTableGolden is the checked-in REST route table.
const routeTableGolden = "testdata/route_table.golden"

// routeTableUpdateEnv, set to 1, rewrites the golden file instead of comparing.
const routeTableUpdateEnv = "QRDB_UPDATE_GOLDEN"

const routeTableHint = "if the change is intended, regenerate the golden file with `make update-public-surface` " +
	"(or `QRDB_UPDATE_GOLDEN=1 go test -tags \"$(make -s print-build-tags)\" -run TestRouteTable_MatchesGolden ./pkg/api/rest/`) and commit it; " +
	"from the v1 freeze a removed or changed route also needs a major version (docs/SPEC.md public-surface-stability)"

// routeTableTagged names the routes registered only under a build tag, so the
// golden file is the full table and a build without the tag expects the rest.
// newRouteTableServer wires these through sqlGuardOptions.
var routeTableTagged = map[string]string{
	"POST /sql/query":    "qrdb_sql",
	"POST /v1/sql/query": "qrdb_sql",
}

// routeTableBuildTags reports which of routeTableTagged's tags this test
// binary was built with.
func routeTableBuildTags() map[string]bool {
	return map[string]bool{"qrdb_sql": routeTableSQL}
}

// newRouteTableServer is newFullyWiredGuardServer plus every remaining
// optional service (DEK, volume pools, invitations), so every routeIf-gated
// route is mounted on the router the table is read from.
func newRouteTableServer(t *testing.T) *Server {
	t.Helper()

	kvSvc := newDefaultKVSvc()
	adminSvc := newDefaultAdminSvc()
	dbSvc := &mockDatabaseService{}

	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatalf("dek keyring: %v", err)
	}
	dekSvc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatalf("dek service: %v", err)
	}

	opts := []ServerOption{
		WithMVCC(&mockMVCCService{}),
		WithTransaction(&mockTransactionService{}),
		WithBatch(&mockBatchService{}),
		WithWatch(&mockWatchService{}),
		WithLease(&mockLeaseService{}),
		WithLock(&mockLockService{}),
		WithIndex(&mockIndexService{}),
		WithTimeSeries(&mockTimeSeriesService{}),
		WithVector(&mockVectorService{}),
		WithEmbedding(&mockEmbeddingService{}),
		WithRAG(&mockRAGService{}),
		WithDatabaseService(dbSvc),
		WithCollectionService(&mockCollectionService{}),
		WithUserService(&mockUserService{}),
		WithRoleService(&mockRoleService{}),
		WithTenantService(&mockTenantService{}),
		WithBackupService(&stubBackupService{}),
		WithRebalanceService(&stubRebalanceService{}),
		WithAuthFactorService(&stubAuthFactorSvc{}),
		WithUserAuthFactorService(&mockUserAuthFactorService{}),
		WithCertProvider(&mockCertProvider{}),
		WithCertEnrollment(&fakeCertEnroll{}),
		WithCABootstrap([]byte(guardCACertPEM)),
		WithClusterKeyReceiver(&fakeClusterKeyReceiver{}),
		WithBarrierService(&mockBarrierService{}),
		WithEncryptionMigrator(guardEncMigrator{}),
		WithCeremonyService(newCoverageCeremonyService()),
		WithCeremonyCA(&coverageCeremonyCA{}),
		WithCredentialService(newCoverageCredentialService()),
		WithPolicyService(stubPolicyService{}),
		WithAuditLogger(&stubAuditLogger{}),
		WithReplicatedAuditLogger(service.NewOptInAuditLogger(&stubAuditLogger{}, &guardEntitlementLookup{}, false)),
		WithGatherer(prometheus.NewRegistry()),
		WithDEKService(dekSvc),                       // gates /v1/dek/*
		WithVolumeService(&volumetest.Service{T: t}), // gates /v1/volume-pools*
		WithInvitations(&fakeInvitations{}),          // gates the invitation routes
	}
	opts = append(opts, sqlGuardOptions(kvSvc, dbSvc)...) // qrdb_sql only

	return NewServer(kvSvc, adminSvc, "127.0.0.1:0", opts...)
}

// registeredRouteTable walks the fully wired server's router and returns
// every "METHOD pattern" it serves.
func registeredRouteTable(t *testing.T) map[string]bool {
	t.Helper()
	srv := newRouteTableServer(t)
	table := map[string]bool{}
	err := chi.Walk(srv.router, func(method, routePattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		table[method+" "+routePattern] = true
		return nil
	})
	if err != nil {
		t.Fatalf("chi.Walk: %v", err)
	}
	return table
}

// TestRouteTable_MatchesGolden fails when a REST route is removed, or one is
// added, without the golden file being regenerated. An additive change also
// fails (the stricter option): every change to the route table is a reviewed
// diff of the golden file.
func TestRouteTable_MatchesGolden(t *testing.T) {
	got := registeredRouteTable(t)
	if len(got) < 200 {
		t.Fatalf("walked only %d routes; newRouteTableServer likely stopped registering routes", len(got))
	}
	built := routeTableBuildTags()

	if os.Getenv(routeTableUpdateEnv) == "1" {
		for _, tag := range routeTableTagged {
			if !built[tag] {
				t.Fatalf("regenerating %s needs every tag-gated route registered; build with %s (make's build tags)", routeTableGolden, tag)
			}
		}
		writeRouteTable(t, got)
		return
	}

	raw, err := os.ReadFile(routeTableGolden)
	if err != nil {
		t.Fatalf("read %s: %v; %s", routeTableGolden, err, routeTableHint)
	}
	want := map[string]bool{}
	for n, line := range strings.Split(string(raw), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		route, tag, tagged := strings.Cut(line, "\t")
		if tagged && routeTableTagged[route] != tag {
			t.Fatalf("%s:%d: route %q is marked %q, but routeTableTagged says %q", routeTableGolden, n+1, route, tag, routeTableTagged[route])
		}
		if tagged && !built[tag] {
			continue // not registered in this build
		}
		want[route] = true
	}

	var removed, added []string
	for route := range want {
		if !got[route] {
			removed = append(removed, "REMOVED "+route)
		}
	}
	for route := range got {
		if !want[route] {
			added = append(added, "ADDED "+route)
		}
	}
	sort.Strings(removed)
	sort.Strings(added)
	if len(removed) > 0 {
		t.Errorf("REST route table: %d route(s) in %s are no longer registered:\n%s\n%s",
			len(removed), routeTableGolden, strings.Join(removed, "\n"), routeTableHint)
	}
	if len(added) > 0 {
		t.Errorf("REST route table: %d registered route(s) are not in %s:\n%s\n%s",
			len(added), routeTableGolden, strings.Join(added, "\n"), routeTableHint)
	}
}

func writeRouteTable(t *testing.T, table map[string]bool) {
	t.Helper()
	routes := make([]string, 0, len(table))
	for r := range table {
		routes = append(routes, r)
	}
	sort.Strings(routes)
	var b strings.Builder
	b.WriteString("# REST route table (SPEC row public-surface-stability), one \"METHOD pattern\" per line.\n")
	b.WriteString("# Generated by pkg/api/rest TestRouteTable_MatchesGolden; regenerate with `make update-public-surface`.\n")
	b.WriteString("# A route registered only under a build tag carries the tag after a tab.\n")
	for _, r := range routes {
		if tag, ok := routeTableTagged[r]; ok {
			r += "\t" + tag
		}
		b.WriteString(r + "\n")
	}
	if err := os.MkdirAll(filepath.Dir(routeTableGolden), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(routeTableGolden, []byte(b.String()), 0o600); err != nil {
		t.Fatalf("write %s: %v", routeTableGolden, err)
	}
	t.Logf("wrote %s (%d routes)", routeTableGolden, len(routes))
}
