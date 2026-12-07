package service_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// newPausingHostVectorServices opens two vector services over one apply
// host; the first proposes through a pausingProposeHost.
func newPausingHostVectorServices(t *testing.T) (*pausingProposeHost, service.VectorService, service.VectorService) {
	t.Helper()
	eng, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCVectorIndex("", nil))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	if err := eng.WarmVectorIndex(); err != nil {
		t.Fatalf("WarmVectorIndex: %v", err)
	}
	local := backend.NewLocalBackend(eng)
	pausing := &pausingProposeHost{Host: local}
	open := func(host service.Host) service.VectorService {
		svc, err := service.NewVectorService(nil, hostVecLogger(t), service.WithVectorApplyHost(host, shard.ShardKV))
		if err != nil {
			t.Fatalf("NewVectorService: %v", err)
		}
		t.Cleanup(func() { closeVectorService(svc) })
		return svc
	}
	return pausing, open(pausing), open(local)
}

// A rebuild that reconfigures the index proposes only its own index keys: a
// namespace key another replica commits after the rebuild read the record
// survives it.
func TestHostVectorStorage_RebuildKeepsAConcurrentNamespaceUpdate(t *testing.T) {
	ctx := context.Background()
	pausing, a, b := newPausingHostVectorServices(t)
	if _, err := b.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "ns", Dimension: 2, IndexConfig: map[string]string{"m": "16", "ef_search": "32"},
		Metadata: map[string]interface{}{"owner": "team"},
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	// B changes keys A's snapshot already holds (ef_search, owner) as well
	// as adding new ones: a rebuild that proposed its whole snapshot would
	// put the old values back.
	pausing.beforePropose = func() {
		if _, err := b.UpdateNamespace(ctx, &service.UpdateNamespaceRequest{
			Namespace: "ns", IndexConfig: map[string]string{"ef_search": "64"},
			Metadata: map[string]interface{}{"owner": "ops", "b": "2"},
		}); err != nil {
			t.Errorf("UpdateNamespace(B): %v", err)
		}
	}
	if _, err := a.RebuildIndex(ctx, &service.RebuildIndexRequest{
		Namespace: "ns", IndexConfig: map[string]string{"ef_construction": "100"},
	}); err != nil {
		t.Fatalf("RebuildIndex(A): %v", err)
	}
	if pausing.beforePropose != nil {
		t.Fatal("the rebuild proposed nothing")
	}
	info, err := b.GetNamespaceInfo(ctx, &service.GetNamespaceInfoRequest{Namespace: "ns"})
	if err != nil {
		t.Fatalf("GetNamespaceInfo: %v", err)
	}
	if info.IndexConfig["m"] != "16" || info.IndexConfig["ef_search"] != "64" || info.IndexConfig["ef_construction"] != "100" {
		t.Fatalf("IndexConfig = %v, want m=16, B's ef_search=64 and ef_construction=100", info.IndexConfig)
	}
	if info.Metadata["owner"] != "ops" || info.Metadata["b"] != "2" {
		t.Fatalf("Metadata = %v, want B's owner=ops and b=2", info.Metadata)
	}
}
