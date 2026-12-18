package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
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

// vectorSink keeps a backup's stored artifacts so a test can read the
// bytes the backup wrote.
type vectorSink struct {
	mu     sync.Mutex
	infos  map[string]service.BackupInfo
	shards map[string]map[uint64][]byte
	envs   map[string]*service.BackupEnvelope
}

func newVectorSink() *vectorSink {
	return &vectorSink{infos: map[string]service.BackupInfo{}, shards: map[string]map[uint64][]byte{}, envs: map[string]*service.BackupEnvelope{}}
}

func (s *vectorSink) Write(_ context.Context, info service.BackupInfo, shards map[uint64][]byte, env *service.BackupEnvelope) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.infos[info.ID], s.shards[info.ID], s.envs[info.ID] = info, shards, env
	return nil
}

func (s *vectorSink) ReadInfo(_ context.Context, id string) (*service.BackupInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	info, ok := s.infos[id]
	if !ok {
		return nil, &service.BackupNotFoundError{ID: id}
	}
	return &info, nil
}

func (s *vectorSink) ReadShards(_ context.Context, id string) (map[uint64][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	shards, ok := s.shards[id]
	if !ok {
		return nil, &service.BackupNotFoundError{ID: id}
	}
	return shards, nil
}

func (s *vectorSink) ReadEnvelope(_ context.Context, id string) (*service.BackupEnvelope, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.envs[id], nil
}

func (s *vectorSink) List(_ context.Context) ([]service.BackupInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]service.BackupInfo, 0, len(s.infos))
	for _, info := range s.infos {
		out = append(out, info)
	}
	return out, nil
}

func (s *vectorSink) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.infos, id)
	delete(s.shards, id)
	delete(s.envs, id)
	return nil
}

// strictVectorNode is a barrier-tenant node whose tenant acme is held to
// strict isolation, with a vector service attached.
func strictVectorNode(t *testing.T) (*StandaloneUnits, service.VectorService) {
	t.Helper()
	units, _, reg := barrierTenantNode(t)
	cat := createAutoUnsealBarrierTenant(t, units, reg, "acme")
	units.AttachCatalog(&isolationCatalog{
		memTenantCatalog: cat,
		policies:         map[string]tenant.TenantIsolationPolicy{"acme": tenant.TenantIsolationPolicyStrict},
	})
	vs := newMemoryVectorService(t)
	attachVectorService(t, units, vs)
	return units, vs
}

func vectorBackupService(t *testing.T, units *StandaloneUnits, keyDir string, sink service.BackupSink) service.BackupServicer {
	t.Helper()
	svc, err := service.NewBackupService(nil, service.WithKeyDir(keyDir),
		service.WithStandaloneUnits(units.Provider("")), service.WithBackupSink(sink))
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	return svc
}

// A strict tenant's vector namespaces travel sealed under the tenant's
// own key (DS-11434): the stored backup never shows them in the clear,
// the operator key alone does not open them, and they restore where the
// tenant's barrier is.
func TestStandaloneUnits_StrictTenantVectorsSealedUnderTenantKey(t *testing.T) {
	ctx := context.Background()
	acmeCtx := tenant.WithTenantID(ctx, "acme")
	keyDir := t.TempDir()
	operatorKey := bytes.Repeat([]byte{0x5a}, 32)
	if err := os.WriteFile(filepath.Join(keyDir, "operator.key"), operatorKey, 0o600); err != nil {
		t.Fatalf("write operator key: %v", err)
	}

	src, srcVectors := strictVectorNode(t)
	key, err := src.Provider("").TenantKey(ctx, "acme")
	if err != nil || key == nil {
		t.Fatalf("acme TenantKey = %v, %v; want its barrier (strict isolation)", key, err)
	}
	seedVectors(t, acmeCtx, srcVectors, "emb")
	want := searchVectors(t, acmeCtx, srcVectors, "emb")
	if len(want) != 5 {
		t.Fatalf("source search = %v; want 5 hits", want)
	}

	sink := newVectorSink()
	svc := vectorBackupService(t, src, keyDir, sink)
	info, err := svc.CreateBackup(ctx, service.BackupOptions{Destination: "local", KeyRef: "operator.key", Tenants: []string{"acme"}})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	stored, err := sink.ReadShards(ctx, info.ID)
	if err != nil || len(stored) == 0 {
		t.Fatalf("stored artifacts = %d, %v; want the acme unit", len(stored), err)
	}
	for idx, data := range stored {
		if bytes.Contains(data, []byte(vectorMarker)) {
			t.Fatalf("artifact %d carries the strict tenant's vectors in the clear", idx)
		}
	}

	// The operator key alone does not open the unit: a node holding the
	// same operator key but another barrier for acme refuses it before
	// any import, and its vector store stays empty.
	other, otherVectors := strictVectorNode(t)
	_, err = vectorBackupService(t, other, keyDir, sink).RestoreBackup(ctx, service.RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}})
	var unavailable *service.BackupTenantKeyUnavailableError
	if !errors.As(err, &unavailable) || unavailable.TenantID != "acme" {
		t.Fatalf("restore under another tenant key = %v; want *BackupTenantKeyUnavailableError for acme", err)
	}
	if list, lerr := otherVectors.ListNamespaces(acmeCtx, &service.ListNamespacesRequest{}); lerr != nil || len(list.Namespaces) != 0 {
		t.Fatalf("namespaces after the refused restore = %+v, %v; want none", list, lerr)
	}

	// Under the tenant's own key the vectors come back whole.
	if _, err := srcVectors.DeleteNamespace(acmeCtx, &service.DeleteNamespaceRequest{Namespace: "emb"}); err != nil {
		t.Fatalf("DeleteNamespace: %v", err)
	}
	if _, err := svc.RestoreBackup(ctx, service.RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("RestoreBackup under the tenant key: %v", err)
	}
	if got := searchVectors(t, acmeCtx, srcVectors, "emb"); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %v; want %v", got, want)
	}
}

// A tenant that holds nothing at all still backs up and restores: its
// empty shard part travels as a part, not as a missing one.
func TestStandaloneUnits_EmptyTenantRoundTrip(t *testing.T) {
	ctx := context.Background()
	src, _, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "acme"}})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the acme unit", capture, err)
	}
	dst, _, dstReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, dst, dstReg, "acme")
	if err := dst.Provider("").RestoreUnit(ctx, capture.Units[0].Unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit of an empty tenant: %v", err)
	}
}

// failingNamespaceLister fails every namespace listing.
type failingNamespaceLister struct {
	service.VectorService
	err   error
	calls int
}

func (f *failingNamespaceLister) ListNamespaces(context.Context, *service.ListNamespacesRequest) (*service.ListNamespacesResponse, error) {
	f.calls++
	return nil, f.err
}

func TestVectorNamespaceLister_NoVectorServiceListsNothing(t *testing.T) {
	names, err := VectorNamespaceLister(nil)(context.Background(), "acme")
	if err != nil || names != nil {
		t.Fatalf("lister without a vector service = %q, %v; want nothing", names, err)
	}
}

func TestVectorNamespaceLister_ReturnsTheListingError(t *testing.T) {
	boom := errors.New("vector store unavailable")
	svc := &failingNamespaceLister{err: boom}
	names, err := VectorNamespaceLister(svc)(context.Background(), "acme")
	if !errors.Is(err, boom) || names != nil {
		t.Fatalf("lister over a failing service = %q, %v; want %v", names, err, boom)
	}
	if svc.calls != 1 {
		t.Fatalf("ListNamespaces called %d times, want 1", svc.calls)
	}
}

func TestDatabaseSelectionPrefixes_EmptyNamespaceSelectsNothing(t *testing.T) {
	// An empty namespace would prefix every key in the store; it must
	// select nothing rather than the whole keyspace.
	if ps := DatabaseSelectionPrefixes(""); ps != nil {
		t.Fatalf("DatabaseSelectionPrefixes(\"\") = %q; want nil", ps)
	}
}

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

// A boot restore runs the system unit before the node's vector store
// exists. The system unit's vector part is held until the store is
// attached and then goes in, so the system tenant's namespaces come back.
func TestStandaloneUnits_BootRestoreStagesSystemVectorsUntilTheStoreIsAttached(t *testing.T) {
	ctx := context.Background()
	src := NewStandaloneUnits(nil)
	src.AttachSystem(memory.NewStorage(), nopFencer{})
	srcVectors := newMemoryVectorService(t)
	attachVectorService(t, src, srcVectors)
	seedVectors(t, ctx, srcVectors, "sysemb")
	want := searchVectors(t, ctx, srcVectors, "sysemb")
	if len(want) != 5 {
		t.Fatalf("source search = %v; want 5 hits", want)
	}
	unit := service.BackupUnit{Kind: service.BackupUnitSystem}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the system unit", capture, err)
	}

	dst := NewStandaloneUnits(nil)
	dst.BeginBootRestore(nil)
	dst.AttachSystem(memory.NewStorage(), nil)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("boot RestoreUnit of the system unit: %v", err)
	}
	dstVectors := newMemoryVectorService(t)
	attachVectorService(t, dst, dstVectors)
	if err := dst.ImportStagedVectors(ctx); err != nil {
		t.Fatalf("ImportStagedVectors: %v", err)
	}
	dst.EndBootRestore()
	if got := searchVectors(t, ctx, dstVectors, "sysemb"); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %v; want %v", got, want)
	}
}

// A boot restore whose system unit holds vectors fails on a node that
// never attaches a vector store, rather than dropping the namespaces.
func TestStandaloneUnits_BootRestoreWithSystemVectorsAndNoStoreFails(t *testing.T) {
	ctx := context.Background()
	src := NewStandaloneUnits(nil)
	src.AttachSystem(memory.NewStorage(), nopFencer{})
	srcVectors := newMemoryVectorService(t)
	attachVectorService(t, src, srcVectors)
	seedVectors(t, ctx, srcVectors, "sysemb")
	unit := service.BackupUnit{Kind: service.BackupUnitSystem}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the system unit", capture, err)
	}

	dst := NewStandaloneUnits(nil)
	dst.BeginBootRestore(nil)
	dst.AttachSystem(memory.NewStorage(), nil)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("boot RestoreUnit of the system unit: %v", err)
	}
	if err := dst.ImportStagedVectors(ctx); err == nil {
		t.Fatal("ImportStagedVectors with no vector store = nil; want an error")
	}
}
