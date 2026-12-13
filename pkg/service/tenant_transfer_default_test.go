package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// exportAcmeViews exports tenant acme from a store over srcViews, whose
// catalog holds the databases named in catalogued.
func exportAcmeViews(t *testing.T, srcViews TenantDatabaseViews, catalogued ...string) (*TenantExportResult, error) {
	t.Helper()
	srcMgr := newTransferManager(t)
	for _, name := range catalogued {
		seedTransferDatabase(t, srcMgr, "acme", name, nil)
	}
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	SetTenantTransferViews(exporter, srcViews)
	return exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE4)})
}

// TestTenantTransferStore_DefaultDatabaseRoundTrip proves the tenant's
// default database, which a client writes by naming no database and which
// has no catalog record, is exported and imported with the catalogued
// ones, and that the import creates no catalog record for it.
func TestTenantTransferStore_DefaultDatabaseRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcViews := newFakeDatabaseViews()
	defaults := map[string]string{"settings/theme": "dark", "k": "v"}
	orders := map[string]string{"o/1": "widget"}
	putThroughView(t, srcViews, "acme", "", defaults)
	putThroughView(t, srcViews, "acme", "orders", orders)
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != tenant.DefaultDatabase {
		t.Fatalf("exported databases = %v, want [orders %s]", got, tenant.DefaultDatabase)
	}

	dstViews := newFakeDatabaseViews()
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}}); err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if got := readThroughView(t, dstViews, "acme", ""); !equalStringMaps(got, defaults) {
		t.Fatalf("default database = %v, want %v", got, defaults)
	}
	if got := readThroughView(t, dstViews, "acme", "orders"); !equalStringMaps(got, orders) {
		t.Fatalf("orders = %v, want %v", got, orders)
	}
	if got := provisioned.created; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("databases created = %v, want [orders]", got)
	}
}

// TestTenantTransferStore_EmptyDefaultDatabaseNotExported proves a tenant
// that never wrote its default database exports only its catalogued ones.
func TestTenantTransferStore_EmptyDefaultDatabaseNotExported(t *testing.T) {
	srcViews := newFakeDatabaseViews()
	putThroughView(t, srcViews, "acme", "orders", map[string]string{"o/1": "widget"})
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("exported databases = %v, want [orders]", got)
	}
}

// TestTenantTransferStore_DefaultDatabaseRefusedOnRaft proves a bundle
// carrying the tenant's default database is refused on the raft rung,
// where every database is its own shard and none is placed under the
// default's empty name, and that the refusal leaves no tenant behind.
func TestTenantTransferStore_DefaultDatabaseRefusedOnRaft(t *testing.T) {
	ctx := context.Background()
	srcViews := newFakeDatabaseViews()
	putThroughView(t, srcViews, "acme", "", map[string]string{"k": "v"})
	putThroughView(t, srcViews, "acme", "orders", map[string]string{"o/1": "widget"})
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	dstViews := newFakeDatabaseViews()
	dstViews.raft["acme"] = true
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationRaft, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}})
	var refused *TenantDatabaseDefaultUnsupportedError
	if !errors.As(err, &refused) {
		t.Fatalf("ImportTenantBundle err = %v, want *TenantDatabaseDefaultUnsupportedError", err)
	}
	if _, err := dstTenants.GetTenant(ctx, "acme"); err == nil {
		t.Fatal("the refused import left tenant acme behind")
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("the refused import left databases %v behind", names)
	}
}

// engineContentViews adds index and time-series engines to the fake
// views, holding the named indexes and metrics for every database.
type engineContentViews struct {
	*fakeDatabaseViews
	indexes []string
	metrics []string
}

func (v engineContentViews) IndexService(string, string) (IndexServicer, error) {
	return listedIndexes{names: v.indexes}, nil
}

func (v engineContentViews) TimeSeriesService(string, string) (TimeSeriesServicer, error) {
	if v.metrics == nil {
		return nil, &CapabilityUnsupportedError{Message: "timeseries: not implemented on this server"}
	}
	return listedMetrics{names: v.metrics}, nil
}

type listedIndexes struct {
	IndexServicer
	names []string
}

func (l listedIndexes) ListIndexes(context.Context) ([]string, error) { return l.names, nil }

type listedMetrics struct {
	TimeSeriesServicer
	names []string
}

func (l listedMetrics) ListMetricsWithConsistency(context.Context, string, int, consistency.ReadOptions) ([]string, error) {
	return l.names, nil
}

// TestTenantTransferStore_RefusesEngineContent proves a database holding
// secondary indexes or time-series points, which live outside the
// namespace a snapshot reads, is refused with a typed error before any
// bundle is made, and that engines holding nothing, or not served, let
// the export through.
func TestTenantTransferStore_RefusesEngineContent(t *testing.T) {
	for _, tc := range []struct {
		name             string
		indexes, metrics []string
		refused          string
	}{
		{name: "index", indexes: []string{"by_email"}, refused: "secondary indexes"},
		{name: "time series", metrics: []string{"cpu"}, refused: "time-series points"},
		{name: "empty engines", metrics: []string{}},
		{name: "no time series engine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := newFakeDatabaseViews()
			putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
			res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, indexes: tc.indexes, metrics: tc.metrics}, "orders")
			if tc.refused == "" {
				if err != nil {
					t.Fatalf("ExportTenantBundle: %v", err)
				}
				return
			}
			var refused *TenantDatabaseEngineContentError
			if !errors.As(err, &refused) || refused.Content != tc.refused || refused.Database != "orders" {
				t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for %s", err, tc.refused)
			}
			if res != nil {
				t.Fatal("a refused export returned a bundle")
			}
		})
	}
}
