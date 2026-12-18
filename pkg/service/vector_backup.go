package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TenantVectorPorter carries one tenant's namespaces in the node's vector
// store in and out of a standalone backup unit. The vector store is a
// node-local store beside the unit's key-value and shard parts, so the
// unit carries it as a part of its own (StandaloneUnitSource.VectorPart),
// sealed with the rest of the unit under the unit's envelope key: a
// strict-isolation tenant's under the tenant's own key (DS-11434).
type TenantVectorPorter interface {
	// ExportTenantVectors returns every namespace tenantID holds, with
	// its configuration and all of its vectors, or nil when it holds
	// none. No vector write lands while the export reads.
	ExportTenantVectors(ctx context.Context, tenantID string) ([]byte, error)
	// ImportTenantVectors writes an export back under tenantID and
	// rebuilds each namespace's index from the imported vectors. A
	// namespace the target already holds refuses the import with
	// NamespaceExistsError. On error nothing of the import is left; on
	// success revert takes the imported namespaces back out, for a unit
	// whose later parts fail.
	ImportTenantVectors(ctx context.Context, tenantID string, data []byte) (revert func(context.Context) error, err error)
}

// vectorUnitNamespace is one namespace of a vector part: its stored
// configuration under its logical name, and its vectors as stored.
type vectorUnitNamespace struct {
	Info    vector.NamespaceInfo  `json:"info"`
	Vectors []*vector.VectorValue `json:"vectors"`
}

// vectorUnitBatch bounds the vectors one storage batch of an import writes.
const vectorUnitBatch = 1000

var _ TenantVectorPorter = (*vectorService)(nil)

// tenantOwns reports whether a namespace scoped to owner belongs to
// tenantID; every spelling of the system tenant is one tenant.
func tenantOwns(tenantID, owner string) bool {
	if tenantid.IsSystem(tenantID) {
		return tenantid.IsSystem(owner)
	}
	return owner == tenantID
}

// TenantVectorsExporter is a TenantVectorPorter that exports several
// tenants' namespaces at one point of its store: a capture of several
// units takes their vector parts together, since a vector write does not
// wait on any unit's write fence.
type TenantVectorsExporter interface {
	// ExportTenantsVectors returns ExportTenantVectors of each of
	// tenantIDs, in order, all read at one point of the store.
	ExportTenantsVectors(ctx context.Context, tenantIDs []string) ([][]byte, error)
}

var _ TenantVectorsExporter = (*vectorService)(nil)

// ExportTenantVectors reads tenantID's namespaces under the service's
// lifecycle lock held exclusively: every storage step of a vector write
// runs under that lock shared (admit), so the export is one point of the
// store, and the backup holds it inside its write fence.
func (v *vectorService) ExportTenantVectors(ctx context.Context, tenantID string) ([]byte, error) {
	out, err := v.ExportTenantsVectors(ctx, []string{tenantID})
	if err != nil {
		return nil, err
	}
	return out[0], nil
}

// ExportTenantsVectors reads each of tenantIDs' namespaces under one hold
// of the service's lifecycle lock, so every export is the same point of
// the store.
func (v *vectorService) ExportTenantsVectors(ctx context.Context, tenantIDs []string) ([][]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil, &VectorServiceClosedError{}
	}
	all, err := v.storage.ListNamespaces(ctx)
	if err != nil {
		return nil, fmt.Errorf("list vector namespaces: %w", err)
	}
	out := make([][]byte, len(tenantIDs))
	for i, tenantID := range tenantIDs {
		if out[i], err = v.exportTenantLocked(ctx, tenantID, all); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// exportTenantLocked is ExportTenantVectors of tenantID over the store's
// namespaces all; the caller holds v.mu exclusively.
func (v *vectorService) exportTenantLocked(ctx context.Context, tenantID string, all []vector.NamespaceInfo) ([]byte, error) {
	var out []vectorUnitNamespace
	for _, info := range all {
		owner, logical := unscopedNamespace(info.Name)
		if !tenantOwns(tenantID, owner) {
			continue
		}
		vecs, scanErr := v.storage.ScanNamespace(ctx, info.Name, nil)
		if scanErr != nil {
			return nil, fmt.Errorf("vector namespace %s: %w", logical, scanErr)
		}
		ns := vectorUnitNamespace{Info: info, Vectors: vecs}
		ns.Info.Name = logical
		ns.Info.VectorCount = 0
		ns.Info.StorageBytes = 0
		out = append(out, ns)
	}
	if len(out) == 0 {
		return nil, nil
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Info.Name < out[j].Info.Name })
	return json.Marshal(out)
}

// ImportTenantVectors writes an export of ExportTenantVectors back under
// tenantID. The namespaces and their vectors are written under the
// lifecycle lock held exclusively, so no write reaches a namespace half
// imported; each namespace's index is then rebuilt from storage.
func (v *vectorService) ImportTenantVectors(ctx context.Context, tenantID string, data []byte) (func(context.Context) error, error) {
	none := func(context.Context) error { return nil }
	if len(data) == 0 {
		return none, nil
	}
	var nss []vectorUnitNamespace
	if err := json.Unmarshal(data, &nss); err != nil {
		return nil, fmt.Errorf("decode vector part: %w", err)
	}
	var created []string
	revert := func(ctx context.Context) error {
		var errs []error
		for _, scoped := range created {
			v.indexMu.Lock()
			delete(v.hnswIndexes, scoped)
			v.indexMu.Unlock()
			if err := v.storage.DeleteNamespace(ctx, scoped); err != nil && !errors.Is(err, vector.ErrNamespaceNotFound) {
				errs = append(errs, fmt.Errorf("vector namespace %s: %w", scoped, err))
			}
		}
		return errors.Join(errs...)
	}
	fail := func(err error) (func(context.Context) error, error) {
		if rerr := revert(context.WithoutCancel(ctx)); rerr != nil {
			err = errors.Join(err, rerr)
		}
		return nil, err
	}
	err := func() error {
		v.mu.Lock()
		defer v.mu.Unlock()
		if v.closed {
			return &VectorServiceClosedError{}
		}
		for _, ns := range nss {
			scoped := scopedNamespace(tenantID, ns.Info.Name)
			info := ns.Info
			info.Name = scoped
			info.VectorCount = 0
			info.StorageBytes = 0
			if err := checkStoredGeometry(scoped, &info); err != nil {
				return err
			}
			if err := v.storage.CreateNamespace(ctx, &info); err != nil {
				if errors.Is(err, vector.ErrNamespaceExists) {
					return &NamespaceExistsError{Namespace: ns.Info.Name}
				}
				return fmt.Errorf("vector namespace %s: %w", ns.Info.Name, err)
			}
			created = append(created, scoped)
			for start := 0; start < len(ns.Vectors); start += vectorUnitBatch {
				end := min(start+vectorUnitBatch, len(ns.Vectors))
				if err := v.storage.BatchUpsertVectors(ctx, scoped, ns.Vectors[start:end]); err != nil {
					return fmt.Errorf("vector namespace %s: %w", ns.Info.Name, err)
				}
			}
		}
		return nil
	}()
	if err != nil {
		return fail(err)
	}
	// The index is rebuilt from the imported records: a cached index of a
	// namespace of the same name (one dropped before) is discarded first.
	for _, scoped := range created {
		v.indexMu.Lock()
		delete(v.hnswIndexes, scoped)
		v.indexMu.Unlock()
		if _, err := v.ensureHNSWIndex(ctx, scoped); err != nil {
			return fail(fmt.Errorf("vector namespace %s: rebuild index: %w", scoped, err))
		}
	}
	return revert, nil
}

// RaftTenantKeyring is a volume tenant's key material a raft backup carries
// (plan 1777 F18, option (b)): the tenant barrier's recovery keyring, the
// root key sealed under the tenant's own recovery domain, never under the
// operator or system key (ruling 1888, DS-11434), and the tenant barrier's
// posture. A raft backup is otherwise shard data only, and a wiped node's
// new system barrier cannot open the tenant's old system-managed wrap.
type RaftTenantKeyring struct {
	TenantID string `json:"tenant_id"`
	// AutoUnseal is the barrier's posture: true for a system-managed
	// tenant.
	AutoUnseal bool `json:"auto_unseal,omitempty"`
	// Keyring is seal.StorageBarrier.ExportRecoveryKeyring's output.
	Keyring []byte `json:"keyring"`
}

// RaftTenantKeyringSource lists the keyrings a raft backup carries: one per
// volume tenant whose barrier has recovery keys, none for any other tenant.
type RaftTenantKeyringSource interface {
	RaftTenantKeyrings(ctx context.Context) ([]RaftTenantKeyring, error)
}

// WithRaftTenantKeyrings makes a raft backup carry src's keyrings inside its
// sealed manifest. Only an encrypted backup has a manifest; a plaintext one
// carries none.
func WithRaftTenantKeyrings(src RaftTenantKeyringSource) BackupServiceOption {
	return func(s *BackupService) {
		s.raftKeyrings = src
	}
}

// CarriedTenantKeyrings returns the tenant keyrings raft backup id carries,
// read from its authenticated manifest (keyRef overrides the recorded key
// reference, as for DecryptBackupShard). A plaintext backup carries none.
func (s *BackupService) CarriedTenantKeyrings(ctx context.Context, id, keyRef string) ([]RaftTenantKeyring, error) {
	entry, err := s.loadEntry(ctx, id)
	if err != nil {
		return nil, err
	}
	if entry.envelope == nil {
		return nil, nil
	}
	_, manifest, err := s.resolveManifest(ctx, entry, keyRef)
	if err != nil {
		return nil, err
	}
	return manifest.Tenants, nil
}
