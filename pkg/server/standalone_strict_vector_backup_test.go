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

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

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
