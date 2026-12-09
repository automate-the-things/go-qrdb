package database

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// StoreMigrationUnsupportedError refuses a node encryption migration for a
// database whose store the migration cannot re-encrypt in place.
type StoreMigrationUnsupportedError struct {
	TenantID string
	Database string
	Reason   string
}

func (e *StoreMigrationUnsupportedError) Error() string {
	return "database " + e.TenantID + "/" + e.Database + " " + e.Reason
}

// NodeEncryptedStoreDirs lists the at-rest store directories of every
// database of m the node barrier encrypts in a store of its own, split by
// store format, for a node encryption migration to re-encrypt beside the
// base store: a file or Pebble binding root (a system or prefix-tenant
// database, an explicit data dir included) and the state store of each
// node-encrypted database group (backend: raft; its pebble and file state
// storage both run a Pebble state machine, memory keeps nothing at rest).
// A database with its own barrier, or an isolated tenant's, is encrypted by
// another barrier and left alone. An objstore database cannot be encrypted
// at rest, and a Pebble binding whose write-ahead log lives under walDir
// (storage.wal_dir) would lose its WAL-only records: both are refused with
// a *StoreMigrationUnsupportedError. A tenant whose home is sealed here
// fails it too (*TenantsSkippedError): its stores cannot be listed, and a
// migration must not run over a partial list. The daemon and the embedded node both
// enumerate through here.
func NodeEncryptedStoreDirs(ctx context.Context, m *Manager, walDir string) (pebbleDirs, fileDirs []string, err error) {
	return encryptedStoreDirs(ctx, m, walDir, nil, func(b *Binding) bool { return b.Encryptor == EncryptorNode })
}

// NodeMemoryDatabases names, as "<tenant>/<name>" and sorted, every database
// this node holds in a memory store, including a raft group whose state
// storage is memory: its data lives only in this process, so
// anything that closes the database manager erases it. Its catalog record is
// read the way NodeEncryptedStoreDirs reads it (a database pinned to another
// node is that node's), and a record naming the memory backend counts even
// where no binding resolves. A tenant whose home is sealed here fails it
// (*TenantsSkippedError): the memory databases that tenant holds are
// unknown, so no partial list is returned for a caller to treat as all.
func NodeMemoryDatabases(ctx context.Context, m *Manager) ([]string, error) {
	if m == nil {
		return nil, nil
	}
	bindings, err := m.migrationBindings(ctx, nil)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []string
	add := func(tenantID, name string) {
		id := tenantID + "/" + name
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, b := range bindings {
		if b.Backend == BackendMemory || (b.Raft != nil && b.Raft.StateStorage == BackendMemory) {
			add(b.TenantID, b.Database)
		}
	}
	metas, err := m.listRecords(ctx, true)
	if err != nil {
		return nil, err
	}
	local := m.LocalNode()
	for _, meta := range metas {
		inMemory := meta.Backend == BackendMemory ||
			(meta.Backend == BackendRaft && meta.Raft != nil && meta.Raft.StateStorage == BackendMemory)
		if !inMemory || (meta.OwnerNode != "" && local != "" && meta.OwnerNode != local) {
			continue
		}
		add(meta.TenantID, meta.Name)
	}
	slices.Sort(out)
	return out, nil
}

// BindingWALReporter is implemented by a BackendFactory whose Pebble
// bindings keep their write-ahead log outside their store directory when
// the node sets storage.wal_dir: StorageWALDir returns that directory, ""
// when every log lives under its store.
type BindingWALReporter interface {
	StorageWALDir() string
}

// BindingWALDirResolver is implemented by a BackendFactory whose bindings
// may keep their write-ahead log outside their store directory:
// BindingWALDir returns the directory the binding b's log is written to, ""
// when it lives under b.DataRoot. A failed create removes it with the root.
type BindingWALDirResolver interface {
	BindingWALDir(b *Binding) string
}

// TenantEncryptedStoreDirs lists the store directories of every database
// tenantID's own barrier encrypts at rest -- a barrier or volume tenant's
// materialized databases -- so the tenant's encryption migration
// re-encrypts them with its Host's stores. It refuses, like
// NodeEncryptedStoreDirs, a store the migration cannot move: an objstore
// database, or a Pebble store whose log the factory keeps under
// storage.wal_dir (BindingWALReporter). Like NodeEncryptedStoreDirs it
// fails when a tenant's home is sealed here (*TenantsSkippedError), with
// no partial list.
func TenantEncryptedStoreDirs(ctx context.Context, m *Manager, tenantID string) (pebbleDirs, fileDirs []string, err error) {
	if m == nil {
		return nil, nil, nil
	}
	walDir := ""
	if r, ok := m.factory.(BindingWALReporter); ok {
		walDir = r.StorageWALDir()
	}
	// A raft binding's group runs on the tenant's own Host or its dedicated
	// shards, whose stores the tenant migration already re-encrypts.
	inTenant := func(meta DatabaseMeta) bool { return meta.TenantID == tenantID }
	return encryptedStoreDirs(ctx, m, walDir, inTenant, func(b *Binding) bool {
		return b.Encryptor == EncryptorTenant && b.TenantID == tenantID && b.Backend != BackendRaft
	})
}

// encryptedStoreDirs lists the store directories of the bindings keep
// selects; see NodeEncryptedStoreDirs.
func encryptedStoreDirs(ctx context.Context, m *Manager, walDir string, scope func(DatabaseMeta) bool, keep func(*Binding) bool) (pebbleDirs, fileDirs []string, err error) {
	if m == nil {
		return nil, nil, nil
	}
	bindings, err := m.migrationBindings(ctx, scope)
	if err != nil {
		return nil, nil, err
	}
	for _, b := range bindings {
		if !keep(b) || b.DataRoot == "" {
			continue
		}
		switch b.Backend {
		case BackendObjstore:
			return nil, nil, &StoreMigrationUnsupportedError{TenantID: b.TenantID, Database: b.Database,
				Reason: "is stored in objstore, which cannot encrypt at rest"}
		case BackendPebble:
			db, err := existingStoreDirs(filepath.Join(b.DataRoot, "pebble"))
			if err != nil {
				return nil, nil, err
			}
			if walDir != "" && len(db) > 0 {
				return nil, nil, &StoreMigrationUnsupportedError{TenantID: b.TenantID, Database: b.Database,
					Reason: "keeps its write-ahead log under storage.wal_dir; encryption migration moves the store directory alone"}
			}
			pebbleDirs = append(pebbleDirs, db...)
		case BackendFile:
			fd, err := existingStoreDirs(filepath.Join(b.DataRoot, "file"))
			if err != nil {
				return nil, nil, err
			}
			fileDirs = append(fileDirs, fd...)
		case BackendRaft:
			if b.Raft != nil && b.Raft.StateStorage == BackendMemory {
				continue
			}
			groups, err := raftGroupStoreDirs(b.DataRoot)
			if err != nil {
				return nil, nil, err
			}
			pebbleDirs = append(pebbleDirs, groups...)
		}
	}
	return pebbleDirs, fileDirs, nil
}

// migrationBindings is RecordBindings with the binding of every backend:
// raft record the factory describes (BindingDescriber) added: a raft-mode
// factory materializes no group store of its own, yet a group's state store
// is encrypted at rest by its binding's encryptor all the same.
func (m *Manager) migrationBindings(ctx context.Context, scope func(DatabaseMeta) bool) ([]*Binding, error) {
	// A database pinned to another node (DatabaseMeta.OwnerNode) has no
	// store here: it is that node's migration that moves it, and resolving
	// it here would inspect, or refuse on, paths this node does not hold.
	// A raft database's group is listed from the literal root on disk,
	// which only the group's replicas hold.
	local := m.LocalNode()
	inScope := scope
	scope = func(meta DatabaseMeta) bool {
		if meta.OwnerNode != "" && local != "" && meta.OwnerNode != local {
			return false
		}
		return inScope == nil || inScope(meta)
	}
	// A record whose drop has not finished still owns its store: it is
	// migrated with the rest, or a later drop retry would meet a store
	// left under the old barrier key.
	bindings, err := m.recordBindings(ctx, true, scope)
	if err != nil {
		return nil, err
	}
	describer, ok := m.factory.(BindingDescriber)
	if !ok {
		return bindings, nil
	}
	seen := make(map[dbKey]bool, len(bindings))
	for _, b := range bindings {
		seen[keyFor(b.TenantID, b.Database)] = true
	}
	metas, err := m.listRecords(ctx, true)
	if err != nil {
		return nil, err
	}
	for _, meta := range metas {
		if meta.Backend != BackendRaft || seen[keyFor(meta.TenantID, meta.Name)] || !scope(meta) {
			continue
		}
		b, err := describer.DescribeBinding(configFromMeta(meta))
		if err != nil {
			return nil, &RecordRootUnresolvedError{Name: meta.Name, TenantID: meta.TenantID, With: meta.Name, Err: err}
		}
		if b != nil {
			bindings = append(bindings, b)
		}
	}
	return bindings, nil
}

// existingStoreDirs returns the directories of dirs that exist.
// StoreInspectError reports a store directory encryption migration could
// not inspect: a permission or I/O error, never a confirmed absence. The
// migration refuses rather than journal an incomplete set of stores.
type StoreInspectError struct {
	Path string
	Err  error
}

func (e *StoreInspectError) Error() string {
	return fmt.Sprintf("encryption migration: inspect store directory %q: %v", e.Path, e.Err)
}

func (e *StoreInspectError) Unwrap() error { return e.Err }

func existingStoreDirs(dirs ...string) ([]string, error) {
	var out []string
	for _, d := range dirs {
		info, err := os.Stat(d)
		switch {
		case err == nil:
			if info.IsDir() {
				out = append(out, d)
			}
		case errors.Is(err, fs.ErrNotExist):
		default:
			return nil, &StoreInspectError{Path: d, Err: err}
		}
	}
	return out, nil
}

// raftGroupStoreDirs lists the shard-<id> group directories directly under
// the literal root (never a glob pattern: a root such as "db[1]" names
// itself, not "db1"). A missing root has no groups; any other read error
// is returned.
func raftGroupStoreDirs(root string) ([]string, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, &StoreInspectError{Path: root, Err: err}
	}
	var groups []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "shard-") {
			groups = append(groups, filepath.Join(root, e.Name()))
		}
	}
	return existingStoreDirs(groups...)
}
