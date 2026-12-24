//go:build qrdb_ts

package lifecycle

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestHomeServices_TimeSeriesOfAHome: a home's metrics keep the node's limit
// on names, and the retention scheduler's engine reads them.
func TestHomeServices_TimeSeriesOfAHome(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	n := &Node{
		StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory,
		homeLimits: homeLimits{timeSeries: []service.TimeSeriesServiceOption{service.WithMaxMetrics(1)}},
	}
	if !AttachLocalTenantHomes(n, f.reg, nil) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	src, ok := homecoord.HomeServices(f.reg).(homeDatabaseSource)
	if !ok {
		t.Fatalf("published source is %T", homecoord.HomeServices(f.reg))
	}
	f.addTenant(t, "acme")
	svcs, err := src.HomeServices("acme")
	if err != nil {
		t.Fatalf("HomeServices: %v", err)
	}

	if err := svcs.TimeSeries.Write(ctx, "m1", 1, time.Now(), nil); err != nil {
		t.Fatalf("first metric: %v", err)
	}
	var limit *service.MetricLimitError
	if err := svcs.TimeSeries.Write(ctx, "m2", 1, time.Now(), nil); !errors.As(err, &limit) {
		t.Errorf("metric past the node's limit = %v, want *service.MetricLimitError", err)
	}
	if names, err := src.SweepServices("acme").TimeSeries.ListMetrics("", 0); err != nil || len(names) != 1 {
		t.Errorf("ListMetrics = %v, %v; want m1", names, err)
	}
}
