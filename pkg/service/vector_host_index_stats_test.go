package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestHostVectorStorage_IndexStatsReportTheSearchedIndex writes through one
// service and reads index statistics through another on the same applied
// engine, as two replicas of one group do: the statistics count the
// engine's index, which every apply updates and every search reads, not the
// reading service's own cache, which the other service's writes never reach.
func TestHostVectorStorage_IndexStatsReportTheSearchedIndex(t *testing.T) {
	engines := map[string]func(t *testing.T) service.Host{
		"mvcc": func(t *testing.T) service.Host {
			eng, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCVectorIndex("", nil))
			if err != nil {
				t.Fatalf("NewMVCCEngine: %v", err)
			}
			if err := eng.WarmVectorIndex(); err != nil {
				t.Fatalf("WarmVectorIndex: %v", err)
			}
			return backend.NewLocalBackend(eng)
		},
		"kv": func(t *testing.T) service.Host {
			eng := engine.NewKVEngine(memory.NewStorage(), engine.WithKVVectorIndex("", nil))
			if err := eng.WarmVectorIndex(); err != nil {
				t.Fatalf("WarmVectorIndex: %v", err)
			}
			return backend.NewLocalBackend(eng)
		},
	}
	for name, newHost := range engines {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			host := newHost(t)
			open := func() service.VectorService {
				svc, err := service.NewVectorService(nil, hostVecLogger(t), service.WithVectorApplyHost(host, shard.ShardKV))
				if err != nil {
					t.Fatalf("NewVectorService: %v", err)
				}
				t.Cleanup(func() { closeVectorService(svc) })
				return svc
			}
			writer, reader := open(), open()
			if _, err := writer.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "ns", Dimension: 2}); err != nil {
				t.Fatalf("CreateNamespace: %v", err)
			}
			for id := uint64(1); id <= 3; id++ {
				if _, err := writer.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "ns", ID: id, Vector: []float32{float32(id), 1}}); err != nil {
					t.Fatalf("UpsertVector(%d): %v", id, err)
				}
			}
			stats, err := reader.GetIndexStats(ctx, &service.GetIndexStatsRequest{Namespace: "ns"})
			if err != nil {
				t.Fatalf("GetIndexStats: %v", err)
			}
			if stats.VectorCount != 3 || stats.IndexSizeBytes == 0 {
				t.Fatalf("stats on the other service = %d vectors, %d bytes; want 3 vectors and a nonzero size", stats.VectorCount, stats.IndexSizeBytes)
			}
			if _, err := writer.DeleteVector(ctx, &service.DeleteVectorRequest{Namespace: "ns", ID: 2}); err != nil {
				t.Fatalf("DeleteVector: %v", err)
			}
			stats, err = reader.GetIndexStats(ctx, &service.GetIndexStatsRequest{Namespace: "ns"})
			if err != nil {
				t.Fatalf("GetIndexStats after delete: %v", err)
			}
			if stats.VectorCount != 2 {
				t.Fatalf("stats after a delete on the other service = %d vectors; want 2", stats.VectorCount)
			}

			// Compaction of a namespace in the replicated store is refused
			// with a typed error, synchronously and asynchronously, never
			// reported done without compacting.
			for _, async := range []bool{false, true} {
				resp, err := reader.CompactNamespace(ctx, &service.CompactNamespaceRequest{Namespace: "ns", Async: async})
				if _, ok := errors.AsType[*service.VectorCompactionUnsupportedError](err); !ok {
					t.Fatalf("CompactNamespace(async=%v) = %+v, %v; want *VectorCompactionUnsupportedError", async, resp, err)
				}
			}
			err = service.NewHostVectorStorage(host, shard.ShardKV).Compact(ctx, "ns")
			if _, ok := errors.AsType[*service.VectorCompactionUnsupportedError](err); !ok {
				t.Fatalf("host storage Compact = %v; want *VectorCompactionUnsupportedError", err)
			}
		})
	}
}
