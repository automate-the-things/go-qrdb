package server

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// vectorMarker is metadata no envelope-sealed unit may show in the clear.
const vectorMarker = "vector-backup-marker-7f3a"

func newMemoryVectorService(t *testing.T) service.VectorService {
	t.Helper()
	l, err := logger.New(logger.Default())
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	vs, err := service.NewVectorService(vectorstorage.NewMemoryVectorStorage(), logger.NewAdapter(l))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return vs
}

// attachVectorService attaches vs to units as a standalone node does.
func attachVectorService(t *testing.T, units *StandaloneUnits, vs service.VectorService) {
	t.Helper()
	porter, ok := vs.(service.TenantVectorPorter)
	if !ok {
		t.Fatal("the vector service carries no TenantVectorPorter")
	}
	units.AttachVectors(VectorNamespaceLister(vs))
	units.AttachVectorPorter(porter)
}

func seedVectors(t *testing.T, ctx context.Context, vs service.VectorService, ns string) {
	t.Helper()
	if _, err := vs.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: ns, Dimension: 3, DistanceMetric: "COSINE"}); err != nil {
		t.Fatalf("CreateNamespace %s: %v", ns, err)
	}
	for id, vec := range map[uint64][]float32{1: {1, 0, 0}, 2: {0.9, 0.1, 0}, 3: {0, 1, 0}, 4: {0, 0, 1}, 5: {0.5, 0.5, 0.1}} {
		if _, err := vs.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: ns, ID: id, Vector: vec,
			Metadata: map[string]interface{}{"tag": vectorMarker}}); err != nil {
			t.Fatalf("UpsertVector %d: %v", id, err)
		}
	}
}

type vectorHit struct {
	ID    uint64
	Score float32
	Tag   interface{}
}

func searchVectors(t *testing.T, ctx context.Context, vs service.VectorService, ns string) []vectorHit {
	t.Helper()
	resp, err := vs.SearchSimilar(ctx, &service.SearchSimilarRequest{Namespace: ns, QueryVector: []float32{1, 0.05, 0}, K: 5, IncludeMetadata: true})
	if err != nil {
		t.Fatalf("SearchSimilar %s: %v", ns, err)
	}
	hits := make([]vectorHit, 0, len(resp.Results))
	for _, r := range resp.Results {
		hits = append(hits, vectorHit{ID: r.ID, Score: r.Score, Tag: r.Metadata["tag"]})
	}
	return hits
}

// A whole-unit backup of a strict (barrier) tenant carries its vector
// namespaces sealed under the tenant's key, and a restore onto a fresh
// node rebuilds them so a vector query returns what it did on the source.
func TestStandaloneUnits_StrictTenantVectorsRoundTrip(t *testing.T) {
	ctx := context.Background()
	acmeCtx := tenant.WithTenantID(ctx, "acme")

	src, _, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	srcVectors := newMemoryVectorService(t)
	attachVectorService(t, src, srcVectors)
	seedVectors(t, acmeCtx, srcVectors, "emb")
	want := searchVectors(t, acmeCtx, srcVectors, "emb")
	if len(want) != 5 {
		t.Fatalf("source search = %v; want 5 hits", want)
	}

	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "acme"}})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the acme unit", capture, err)
	}
	acme := capture.Units[0]

	dst, _, dstReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, dst, dstReg, "acme")
	dstVectors := newMemoryVectorService(t)
	attachVectorService(t, dst, dstVectors)
	if err := dst.Provider("").CheckRestoreTargets(ctx, []service.BackupUnit{acme.Unit}, false); err != nil {
		t.Fatalf("CheckRestoreTargets: %v", err)
	}
	if err := dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	if got := searchVectors(t, acmeCtx, dstVectors, "emb"); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %v; want %v", got, want)
	}
	// The namespace is the tenant's: the system tenant does not see it.
	// (A search of a namespace the caller does not hold returns no hits,
	// not an error, so the check is on what it lists and finds.)
	sysList, err := dstVectors.ListNamespaces(ctx, &service.ListNamespacesRequest{})
	if err != nil {
		t.Fatalf("system ListNamespaces: %v", err)
	}
	for _, ns := range sysList.Namespaces {
		if ns.Namespace == "emb" {
			t.Fatal("the restored namespace is listed for the system tenant")
		}
	}
	if resp, err := dstVectors.SearchSimilar(ctx, &service.SearchSimilarRequest{Namespace: "emb", QueryVector: []float32{1, 0, 0}, K: 1}); err == nil && len(resp.Results) != 0 {
		t.Fatalf("the restored namespace is visible to the system tenant: %v", resp.Results)
	}

	// A target tenant that already holds a vector namespace is not empty,
	// and the refused restore leaves its namespace as it was.
	busy, _, busyReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, busy, busyReg, "acme")
	busyVectors := newMemoryVectorService(t)
	attachVectorService(t, busy, busyVectors)
	if _, err := busyVectors.CreateNamespace(acmeCtx, &service.CreateNamespaceRequest{Namespace: "live", Dimension: 2, DistanceMetric: "COSINE"}); err != nil {
		t.Fatalf("CreateNamespace live: %v", err)
	}
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := busy.Provider("").CheckRestoreTargets(ctx, []service.BackupUnit{acme.Unit}, false); !errors.As(err, &notEmpty) {
		t.Fatalf("CheckRestoreTargets over a vector namespace = %v; want RestoreTargetNotEmptyError", err)
	}
	if err := busy.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit over a vector namespace = %v; want RestoreTargetNotEmptyError", err)
	}
	list, err := busyVectors.ListNamespaces(acmeCtx, &service.ListNamespacesRequest{})
	if err != nil || len(list.Namespaces) != 1 || list.Namespaces[0].Namespace != "live" {
		t.Fatalf("namespaces after the refused restore = %+v, %v; want only live", list, err)
	}

	// A target without a vector store to take the part refuses the unit.
	bare, _, bareReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, bare, bareReg, "acme")
	var refused *service.BackupRestoreError
	if err := bare.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); !errors.As(err, &refused) {
		t.Fatalf("RestoreUnit onto a node without a vector store = %v; want BackupRestoreError", err)
	}
}

// The system unit's vector namespaces ride its backup the same way.
func TestStandaloneUnits_SystemVectorsRoundTrip(t *testing.T) {
	ctx := context.Background()
	src, _, _ := barrierTenantNode(t)
	srcVectors := newMemoryVectorService(t)
	attachVectorService(t, src, srcVectors)
	seedVectors(t, ctx, srcVectors, "sys-emb")
	want := searchVectors(t, ctx, srcVectors, "sys-emb")

	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitSystem}})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the system unit", capture, err)
	}
	dst, _, _ := barrierTenantNode(t)
	dstVectors := newMemoryVectorService(t)
	attachVectorService(t, dst, dstVectors)
	if err := dst.Provider("").RestoreUnit(ctx, capture.Units[0].Unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	if got := searchVectors(t, ctx, dstVectors, "sys-emb"); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %v; want %v", got, want)
	}
}
