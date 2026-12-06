package service_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// pausingProposeHost runs beforePropose once, just before the next proposal
// reaches the group: the window between a replica's existence read and its
// write in which another replica's write can land.
type pausingProposeHost struct {
	service.Host
	beforePropose func()
}

func (h *pausingProposeHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	if hook := h.beforePropose; hook != nil {
		h.beforePropose = nil
		hook()
	}
	return h.Host.SyncPropose(ctx, shardID, cmd)
}

// Two replicas of one group that upsert the same missing vector cannot both
// report it created: the group's apply decides, not a read before it.
func TestHostVectorStorage_ConcurrentUpsertsCreateOnce(t *testing.T) {
	ctx := context.Background()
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
	a, b := open(pausing), open(local)
	if _, err := b.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "ns", Dimension: 2}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}

	var fromB *service.UpsertVectorResponse
	pausing.beforePropose = func() {
		var err error
		if fromB, err = b.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "ns", ID: 7, Vector: []float32{0, 1}}); err != nil {
			t.Errorf("UpsertVector(B): %v", err)
		}
	}
	fromA, err := a.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "ns", ID: 7, Vector: []float32{1, 0}})
	if err != nil {
		t.Fatalf("UpsertVector(A): %v", err)
	}
	if fromB == nil {
		t.Fatal("B's upsert did not run between A's read and A's write")
	}
	if !fromB.Created || fromA.Created {
		t.Fatalf("created: B=%v A=%v, want only B (it wrote first)", fromB.Created, fromA.Created)
	}
}
