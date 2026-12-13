package service

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// steppingVectors is a vector store a write reaches between any two of its
// exports: each export call returns its tenants at the store's current
// version and a vector write then moves the version on. A vector write
// does not wait on any unit's write fence, so only one export call is one
// point of the store.
type steppingVectors struct {
	mu      sync.Mutex
	version int
}

func (v *steppingVectors) ExportTenantVectors(_ context.Context, tenantID string) ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := fmt.Sprintf("%s@%d", tenantID, v.version)
	v.version++
	return []byte(out), nil
}

func (v *steppingVectors) ExportTenantsVectors(_ context.Context, tenantIDs []string) ([][]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([][]byte, len(tenantIDs))
	for i, id := range tenantIDs {
		out[i] = []byte(fmt.Sprintf("%s@%d", id, v.version))
	}
	v.version++
	return out, nil
}

func (v *steppingVectors) ImportTenantVectors(context.Context, string, []byte) (func(context.Context) error, error) {
	return func(context.Context) error { return nil }, nil
}

// porterVectorPart binds a TenantVectorPorter to one tenant, as a node's
// units do.
type porterVectorPart struct {
	porter   TenantVectorPorter
	tenantID string
}

func (p porterVectorPart) Export(ctx context.Context) ([]byte, error) {
	return p.porter.ExportTenantVectors(ctx, p.tenantID)
}

func (p porterVectorPart) Import(ctx context.Context, data []byte) (func(context.Context) error, error) {
	return p.porter.ImportTenantVectors(ctx, p.tenantID, data)
}

func (p porterVectorPart) TenantVectors() (TenantVectorPorter, string) { return p.porter, p.tenantID }

// A capture of several units takes their vector parts at one point of the
// vector store, so a vector write between two units' exports cannot show
// in one unit's part without the writes before it in another's.
func TestStandaloneBackup_VectorPartsAreOnePointOfTheVectorStore(t *testing.T) {
	ctx := context.Background()
	vectors := &steppingVectors{}
	stores := map[string]storage.Storage{"": memory.NewStorage(), "acme": memory.NewStorage()}
	sources := func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{
			{Unit: BackupUnit{Kind: BackupUnitSystem}, Store: stores[""], VectorPart: porterVectorPart{vectors, "system"}},
			{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}, Store: stores["acme"], VectorPart: porterVectorPart{vectors, "acme"}},
		}, nil
	}
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	p := NewLocalUnitProvider(fence, sources, filepath.Join(t.TempDir(), "audit.trail"))

	capture, err := p.Capture(ctx, []BackupUnit{{Kind: BackupUnitSystem}, {Kind: BackupUnitTenant, TenantID: "acme"}})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	got := map[string]string{}
	for _, u := range capture.Units {
		_, _, _, vectorPart, err := decodeUnitParts(u.Data)
		if err != nil {
			t.Fatalf("decode unit %s: %v", u.Unit.Name(), err)
		}
		got[u.Unit.Name()] = string(vectorPart)
	}
	want := map[string]string{BackupUnit{Kind: BackupUnitSystem}.Name(): "system@0", BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}.Name(): "acme@0"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("vector parts = %v; want %v (one point of the vector store)", got, want)
	}
}
