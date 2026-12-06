package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestStandaloneUnits_VectorStoreRefusesWholeCapture proves a whole-unit
// capture is refused while the unit's tenant holds namespaces in the
// node's vector store, which no unit carries: before, the capture
// reported success and a node restored from it had none of the vectors.
// A capture naming databases, which hold no vector namespace, still runs.
func TestStandaloneUnits_VectorStoreRefusesWholeCapture(t *testing.T) {
	ctx := context.Background()
	l, err := logger.New(logger.Default())
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	vectors, err := service.NewVectorService(vectorstorage.NewMemoryVectorStorage(), logger.NewAdapter(l))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}

	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	systemStore := memory.NewStorage()
	seedDatabase(t, systemStore, "db1")
	units := NewStandaloneUnits([]string{"db1"})
	units.AttachSystem(systemStore, nopFencer{})
	units.AttachTenants(reg, hostReg)
	units.AttachVectors(VectorNamespaceLister(vectors))

	whole := []service.BackupUnit{{Kind: service.BackupUnitSystem}, {Kind: service.BackupUnitTenant, TenantID: "acme"}}
	if _, err := units.Provider("").Capture(ctx, whole); err != nil {
		t.Fatalf("Capture with no vectors on the node: %v", err)
	}

	for _, tc := range []struct {
		name   string
		tenant string
		unit   service.BackupUnit
	}{
		{name: "system", tenant: "", unit: service.BackupUnit{Kind: service.BackupUnitSystem}},
		{name: "tenant", tenant: "acme", unit: service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nsCtx := ctx
			if tc.tenant != "" {
				nsCtx = tenant.WithTenantID(ctx, tc.tenant)
			}
			ns := "emb-" + tc.name
			if _, err := vectors.CreateNamespace(nsCtx, &service.CreateNamespaceRequest{Namespace: ns, Dimension: 3, DistanceMetric: "COSINE"}); err != nil {
				t.Fatalf("CreateNamespace: %v", err)
			}
			_, err := units.Provider("").Capture(ctx, []service.BackupUnit{tc.unit})
			var create *service.BackupCreateError
			var refused *service.BackupVectorStoreError
			if !errors.As(err, &create) || !errors.As(err, &refused) || refused.Namespace != ns {
				t.Fatalf("whole %s capture over vector namespace %s = %v; want BackupVectorStoreError", tc.name, ns, err)
			}
		})
	}

	named := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	if _, err := units.Provider("").Capture(ctx, []service.BackupUnit{named}); err != nil {
		t.Fatalf("Capture naming db1 beside vector namespaces: %v", err)
	}
}
