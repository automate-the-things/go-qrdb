// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package database

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// ---------------------------------------------------------------------------
// What the Manager remembers after a database is gone
//
// The catalog record of a dropped database is removed, but one fact about it
// must outlive it on this node: that the name was DROPPED here, so its store
// holds a tombstone. A create of the name with no reclaimer attached cannot
// replace the tombstone with a live incarnation, and must be refused rather
// than produce a database that refuses every write (droppedHere).
//
// The shard IDs a dropped database used are NOT remembered here. A
// dedicated-raft database's shard stands in for its incarnation, which holds
// only if a shard ID is never issued twice; that is the replicated claimer's
// guarantee (shard.Claimer), recorded in the store rather than on this node's
// disk, so it survives a restart, a restore into a fresh data directory and
// a create through another node alike.
// ---------------------------------------------------------------------------

// droppedDir holds one empty file per database this node dropped and has not
// created again, at the database's (tenant, name) path (tenantScopedPath).
const droppedDir = "dropped"

// ShardIDClaimer issues shard IDs that are unique across a cluster.
// *shard.Claimer is the implementation; the interface keeps this package
// independent of the store the claims are made in.
type ShardIDClaimer interface {
	ClaimShardID(ctx context.Context) (uint64, error)
}

// SetShardIDClaimer makes every raft database this Manager creates take its
// shard ID from c.
//
// It exists for the same ordering reason SetKeyspaceReclaimer does: the
// Manager is built before the replicated system store the claims are made in.
// Every composition that builds the data plane (lifecycle.BuildServices) wires
// one, in standalone and raft mode alike, so a shard ID's issue is recorded in
// the store and nowhere on the node's disk. A Manager with none refuses raft
// creates.
//
// It is the one way to set the claimer: no production composition has the
// replicated store when it constructs the Manager, so a construction option
// would only ever serve tests. The claimer is held in an atomic pointer, so a
// create racing the composition sees either no claimer (and refuses) or the
// one set, never a torn value. A nil c clears it.
func (m *Manager) SetShardIDClaimer(c ShardIDClaimer) {
	if c == nil {
		m.claimer.Store(nil)
		return
	}
	m.claimer.Store(&claimerRef{c})
}

// claimerRef boxes a ShardIDClaimer so the Manager can hold it in an
// atomic.Pointer.
type claimerRef struct{ ShardIDClaimer }

// issueShardID returns the shard ID for a raft database being created. The
// claimer is the only issuer: its record lives in the replicated store, so an
// ID is issued once in the cluster's lifetime, survives a restore into a fresh
// data directory, and behaves identically in standalone and raft mode.
func (m *Manager) issueShardID(ctx context.Context) (uint64, error) {
	ref := m.claimer.Load()
	if ref == nil {
		return 0, &ShardIssuerRequiredError{}
	}
	id, err := ref.ClaimShardID(ctx)
	if err != nil {
		return 0, &ShardIDClaimError{Err: err}
	}
	return id, nil
}

// ClaimShardID claims a cluster-unique shard ID from the replicated ledger
// for a Raft group that is not a catalog database -- an isolated tenant's home
// group. Catalog databases take theirs inside Create.
func (m *Manager) ClaimShardID(ctx context.Context) (uint64, error) {
	return m.issueShardID(ctx)
}

// recordDrop remembers that tenantID's database name was dropped on this node.
func (m *Manager) recordDrop(tenantID, name string) error {
	return publishLedgerFile(filepath.Join(m.dataDir, droppedDir), m.dropEntry(tenantID, name), nil)
}

// syncLedgerDir makes a ledger directory's entries durable; a test replaces
// it to fail one sync.
var syncLedgerDir = fsync.Dir

// publishLedgerFile durably publishes a ledger entry at path, under the
// ledger directory root: it creates the missing directories, fsyncs the
// parent of every directory from root down to the entry's -- present or
// not, so a retry or a concurrent publication makes the whole chain durable
// even when an earlier one created it and failed before its syncs -- writes
// the file atomically and then fsyncs the entry's directory, so an entry
// reported recorded survives a crash. writeFileAtomic's own directory sync
// is best-effort; a ledger entry's is not, and a failure is returned.
func publishLedgerFile(root, path string, data []byte) error {
	root = filepath.Clean(root)
	dir := filepath.Dir(path)
	rel, err := filepath.Rel(root, dir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return &MetaWriteError{Path: dir, Err: errors.New("ledger entry is outside its ledger root " + root)}
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return &MetaWriteError{Path: dir, Err: err}
	}
	// Every directory from the ledger root down to the entry's, outermost
	// first. Each one's parent is synced on every call, not only when this
	// call made it: a directory present now may be one an earlier or a
	// concurrent publication made and failed to make durable.
	chain := []string{root}
	if rel != "." {
		d := root
		for _, elem := range strings.Split(rel, string(filepath.Separator)) {
			d = filepath.Join(d, elem)
			chain = append(chain, d)
		}
	}
	for _, d := range chain {
		parent := filepath.Dir(d)
		if err := syncLedgerDir(parent); err != nil {
			return &MetaWriteError{Path: parent, Err: err}
		}
	}
	if err := writeFileAtomic(dir, filepath.Base(path), data); err != nil {
		return err
	}
	if err := syncLedgerDir(dir); err != nil {
		return &MetaWriteError{Path: dir, Err: err}
	}
	return nil
}

// DatabaseScopedPath is the directory under root that belongs to the
// database tenantID/name alone, spelled as the manager spells every
// per-database directory (a system-tenant database directly under root, a
// tenant's under its hashed tenant directory). The local object-storage
// provider roots each database here (objstoredb), so no two databases share
// or reclaim one root.
func DatabaseScopedPath(root, tenantID, name string) string {
	return tenantScopedPath(root, tenantID, name)
}

// objstoreJournalSuffix names a local provider's sibling journal tree: the
// objstore engine keeps a walked root's commit journal at root + ".journal"
// (pkg/storage/objstore journalTreeSuffix).
const objstoreJournalSuffix = ".journal"

// objstoreLocalRoots returns the filesystem trees a local-provider objstore
// database's store occupies: its database-scoped data root and the sibling
// journal tree. Any other provider, or a local provider without a path,
// occupies none on this node.
func objstoreLocalRoots(oc *DatabaseObjstoreConfig, tenantID, name string) []string {
	if oc == nil || oc.Provider != "local" || oc.Settings["path"] == "" {
		return nil
	}
	root := filepath.Clean(DatabaseScopedPath(oc.Settings["path"], tenantID, name))
	return []string{root, root + objstoreJournalSuffix}
}

// validateObjstoreRoots runs validateDataDir over the trees a local-provider
// objstore database's store occupies. objstoredb derives them from the
// provider path, so cfg.DataDir does not name them, and a tree placed inside
// another database's directory would be deleted with that database's drop.
func (m *Manager) validateObjstoreRoots(tenantID, name string, oc *DatabaseObjstoreConfig) error {
	for _, root := range objstoreLocalRoots(oc, tenantID, name) {
		// A root that does not resolve (a path component is a file, the
		// provider is down) holds no tree to collide with; the provider's
		// open reports it, and the record stays droppable.
		var invalid *InvalidDataDirError
		if err := m.validateDataDir(tenantID, name, root); err != nil && !errors.As(err, &invalid) {
			return err
		}
	}
	return nil
}

// WasDropped reports whether tenantID's database name was dropped on this
// node and not created again since: its store holds the dropped tombstone. A
// resolution that finds no catalog record uses it to tell "never a database
// here" from "dropped".
func (m *Manager) WasDropped(tenantID, name string) (bool, error) {
	return m.droppedHere(tenantID, name)
}

// droppedHere reports whether tenantID's database name was dropped on this
// node and not created again since.
func (m *Manager) droppedHere(tenantID, name string) (bool, error) {
	path := m.dropEntry(tenantID, name)
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, &MetaReadError{Path: path, Err: err}
	}
	return true, nil
}

// forgetDrop clears the record of an earlier drop of tenantID's database
// name, once a database of that name has been created again and marked live.
func (m *Manager) forgetDrop(tenantID, name string) error {
	path := m.dropEntry(tenantID, name)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return &MetaWriteError{Path: path, Err: err}
	}
	return nil
}

// dropEntry is the ledger file for tenantID's database name. It is keyed by
// both, as the database is: one tenant's drop says nothing about another
// tenant's database of the same name.
func (m *Manager) dropEntry(tenantID, name string) string {
	return tenantScopedPath(filepath.Join(m.dataDir, droppedDir), tenantID, name)
}

// keptFenceDir holds one file per database whose drop fence a failed drop
// pinned on this node (KeepFenceOnFailure) without the catalog recording it:
// the claim that would have marked the record dropping is the write that
// failed. The file holds the fenced incarnation, so a restart reopens that
// incarnation fenced and a database created later under the name is not.
const keptFenceDir = "fence-kept"

// recordKeptFence durably records that db's drop fence is pinned on this
// node until a retried drop removes it.
func (m *Manager) recordKeptFence(db *Database) error {
	path := m.keptFenceEntry(db.TenantID(), db.Name())
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return &MetaWriteError{Path: dir, Err: err}
	}
	return writeFileAtomic(dir, filepath.Base(path), []byte(db.Incarnation()))
}

// keptFenceHolds reports whether a kept-fence record pins the fence of
// tenantID's database name at incarnation. A record that cannot be read
// pins it: the fence fails closed.
func (m *Manager) keptFenceHolds(tenantID, name, incarnation string) bool {
	path := m.keptFenceEntry(tenantID, name)
	// Read through the record's directory, as releaseEntries reads its
	// ledger: the file name is the single element tenantScopedPath spells.
	raw, err := fs.ReadFile(os.DirFS(filepath.Dir(path)), filepath.Base(path))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false
		}
		m.logger.Warn("kept drop fence record unreadable: the database stays fenced",
			slog.String("name", name), slog.Any("error", err))
		return true
	}
	return string(raw) == incarnation
}

// forgetKeptFence removes the kept-fence record of tenantID's database name
// once its drop has landed.
func (m *Manager) forgetKeptFence(tenantID, name string) error {
	path := m.keptFenceEntry(tenantID, name)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return &MetaWriteError{Path: path, Err: err}
	}
	return nil
}

// keptFenceEntry is the kept-fence record file for tenantID's database name.
func (m *Manager) keptFenceEntry(tenantID, name string) string {
	return tenantScopedPath(filepath.Join(m.dataDir, keptFenceDir), tenantID, name)
}

// releasingDir holds one file per object-storage database this node dropped
// whose provider namespace it has not yet released: a directory at the
// database's (tenant, name) path (tenantScopedPath) holding one file per
// dropped incarnation (releaseEntryFile). A drop records the entry before
// its catalog delete and forgets it once the namespace is released (drop,
// steps 4 and 6), so a release that failed, or never ran because the node
// stopped between the two, is retried (retryNamespaceReleases).
const releasingDir = "releasing"

// releaseEntry is a releasingDir file: what reopening a dropped database's
// namespace as its owner needs. Objstore carries the credential file paths,
// never their contents (DatabaseObjstoreConfig).
type releaseEntry struct {
	Backend  BackendType             `json:"backend"`
	TenantID string                  `json:"tenant_id,omitempty"`
	Name     string                  `json:"name"`
	Objstore *DatabaseObjstoreConfig `json:"objstore,omitempty"`
	// Incarnation is the dropped database's incarnation (Database.Incarnation):
	// the ledger keeps one entry per incarnation, so a name dropped,
	// re-created and dropped again keeps every namespace it must release.
	Incarnation string `json:"incarnation,omitempty"`

	// file is the entry's file name in its name's directory
	// (releaseEntryFile), set when the entry is read back.
	file string
}

// config is the DatabaseConfig the entry's namespace reopens under: as the
// dropped incarnation, so a namespace a successor owns is refused, not
// reclaimed (releaseDatabaseNamespace).
func (e releaseEntry) config() DatabaseConfig {
	return DatabaseConfig{TenantID: e.TenantID, Name: e.Name, Backend: e.Backend, Objstore: e.Objstore, Incarnation: e.Incarnation}
}

// recordRelease durably records that cfg's namespace awaits its release.
func (m *Manager) recordRelease(key dbKey, cfg DatabaseConfig, incarnation string) (string, error) {
	file, err := releaseEntryFile(incarnation)
	if err != nil {
		return "", err
	}
	// The configuration's own tenant and name, not the key's: the namespace
	// owner is spelled from the configuration (objstoredb).
	data, err := json.Marshal(releaseEntry{Backend: cfg.Backend, TenantID: cfg.TenantID, Name: cfg.Name, Objstore: cfg.Objstore, Incarnation: incarnation})
	if err != nil {
		return "", err
	}
	if err := publishLedgerFile(filepath.Join(m.dataDir, releasingDir), m.releaseEntryPath(key.tenant, key.name, file), data); err != nil {
		return "", err
	}
	return file, nil
}

// forgetRelease removes the release entry of tenantID's database name; an
// absent entry is not an error.
func (m *Manager) forgetRelease(tenantID, name, file string) error {
	if file == "" {
		// No entry was recorded (a database that is not object storage).
		return nil
	}
	path := m.releaseEntryPath(tenantID, name, file)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return &MetaWriteError{Path: path, Err: err}
	}
	// The name's directory goes with its last entry; another incarnation's
	// entry keeps it (ENOTEMPTY), which is not an error.
	_ = os.Remove(filepath.Dir(path))
	return nil
}

// releaseEntries returns every release entry this node holds. A file that
// does not parse is skipped and logged, never fatal.
func (m *Manager) releaseEntries() ([]releaseEntry, error) {
	root := filepath.Join(m.dataDir, releasingDir)
	if _, err := os.Stat(root); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	fsys := os.DirFS(root)
	var entries []releaseEntry
	err := fs.WalkDir(fsys, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return &MetaReadError{Path: filepath.Join(root, path), Err: err}
		}
		// writeFileAtomic's temporary files start with a dot.
		if d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		data, err := fs.ReadFile(fsys, path)
		if err != nil {
			return &MetaReadError{Path: filepath.Join(root, path), Err: err}
		}
		var entry releaseEntry
		if err := json.Unmarshal(data, &entry); err != nil || !m.validReleaseEntry(entry, filepath.Join(root, path), d.Name()) {
			m.logger.Warn("skipping an unreadable object-storage namespace release entry", slog.String("path", filepath.Join(root, path)))
			return nil
		}
		entry.file = d.Name()
		entries = append(entries, entry)
		return nil
	})
	return entries, err
}

// validReleaseEntry reports whether entry, read from path (file name file),
// is a release entry recordRelease wrote: an object-storage entry whose
// file sits at the canonical path its own tenant, name and incarnation
// spell. Any other file under releasingDir is not a cleanup instruction
// (Codex round 36 P1 #8): retrying it would release a namespace no drop
// recorded, and forgetting it would remove a file the entry does not name.
func (m *Manager) validReleaseEntry(entry releaseEntry, path, file string) bool {
	if entry.Name == "" || entry.Backend != BackendObjstore || entry.Objstore == nil {
		return false
	}
	if entry.Incarnation == "" {
		token := strings.TrimPrefix(file, "-")
		if token == file || token == "" {
			return false
		}
		for _, c := range token {
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
	} else if want, err := releaseEntryFile(entry.Incarnation); err != nil || want != file {
		return false
	}
	return filepath.Clean(path) == m.releaseEntryPath(tenantid.Normalize(entry.TenantID), entry.Name, file)
}

// releaseEntryPath is where tenantID's database name has its release entry.
func (m *Manager) releaseEntryPath(tenantID, name, file string) string {
	return filepath.Join(tenantScopedPath(filepath.Join(m.dataDir, releasingDir), tenantID, name), file)
}

// releaseEntryFile names a drop's release entry inside its name's directory,
// so the ledger keeps one entry per dropped database incarnation and a name
// dropped, re-created and dropped again keeps every namespace it must
// release. An incarnation is NewIncarnation's lowercase hex, a single safe
// path element, and names its entry (a retried drop of the same incarnation
// rewrites it); any other value is named by its hex SHA-256. A database
// without one -- a provisioned database -- shares the empty incarnation with every re-creation of its name,
// so each of its drops gets a fresh token instead, prefixed "-" so it can
// never equal an incarnation's name.
func releaseEntryFile(incarnation string) (string, error) {
	if incarnation == "" {
		token, err := NewIncarnation()
		if err != nil {
			return "", err
		}
		return "-" + token, nil
	}
	for _, c := range incarnation {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			sum := sha256.Sum256([]byte(incarnation))
			return "sha256-" + hex.EncodeToString(sum[:]), nil
		}
	}
	return incarnation, nil
}

// retryNamespaceReleases releases the namespace of every release entry this
// node holds whose database is gone from the catalog, and forgets each one
// released. It never fails: a release that fails again keeps its entry for
// the next retry and is logged. An entry whose name a drop is still working
// on here, or whose catalog record still carries the drop's fence, is left
// to that drop. An entry whose name has a live record again was re-created:
// when that database holds the entry's namespace the entry is forgotten (a
// release would be refused anyway: the owner names the incarnation); when it provably holds another one
// (ObjectStorageNamespacer) the old namespace is released; when that cannot
// be told the entry is kept and logged. Each entry is handled under its name's claim,
// so no create or open of the name runs meanwhile.
func (m *Manager) retryNamespaceReleases(ctx context.Context) {
	cat, err := m.catalog("retry object-storage namespace releases")
	if err != nil {
		return
	}
	entries, err := m.releaseEntries()
	if err != nil {
		m.logger.Warn("failed to read the object-storage namespace release entries", slog.String("error", err.Error()))
		return
	}
	for _, entry := range entries {
		m.retryNamespaceRelease(ctx, cat, entry)
	}
}

// retryNamespaceRelease handles one release entry (retryNamespaceReleases).
func (m *Manager) retryNamespaceRelease(ctx context.Context, cat Catalog, entry releaseEntry) {
	key := keyFor(entry.TenantID, entry.Name)
	if _, dropping := m.dropping.Load(key); dropping {
		return
	}
	unclaim, claimed := m.tryClaim(key)
	if !claimed {
		return
	}
	defer unclaim()
	warn := func(msg string, err error) {
		m.logger.Warn(msg, slog.String("tenant", entry.TenantID), slog.String("name", entry.Name), slog.String("error", err.Error()))
	}
	meta, err := cat.Get(ctx, entry.TenantID, entry.Name)
	if err == nil {
		if meta.Incarnation == entry.Incarnation {
			// The record is the entry's own incarnation: either the drop
			// that recorded the entry is still under way, or a failed
			// create recorded it and could not remove its own record
			// (CatalogOrphanError). Neither is a re-created name; the entry
			// is kept, and the record's drop releases the namespace and
			// forgets it.
			if !meta.Dropping {
				m.logger.Info("object-storage namespace release kept while its own record is live",
					slog.String("tenant", entry.TenantID), slog.String("name", entry.Name))
			}
			return
		}
		// The name was re-created. The successor's open is refused while
		// the owner marker names the dropped incarnation, and an owned open
		// never adopts data no owner recorded, so the successor holds no
		// record of the namespace until the release is done: the release
		// reclaims the dropped incarnation's namespace whole, and is done
		// at once when the marker is gone or names the successor.
	} else {
		var notFound *NotFoundError
		if !errors.As(err, &notFound) {
			warn("object-storage namespace release not retried", err)
			return
		}
	}
	if err := m.releaseDatabaseNamespace(key, entry.config()); err != nil {
		warn("object-storage namespace release retry failed", err)
		return
	}
	if err := m.releaseNamespaceClaim(ctx, cat, entry.config()); err != nil {
		warn("object-storage namespace claim release retry failed", err)
		return
	}
	if err := m.forgetRelease(key.tenant, key.name, entry.file); err != nil {
		warn("failed to forget a released object-storage namespace", err)
		return
	}
	m.logger.Info("object-storage namespace of a dropped database released",
		slog.String("tenant", entry.TenantID), slog.String("name", entry.Name))
}

// sameObjectStorageNamespace reports whether the live configuration holds
// the dropped one's provider namespace. A live database that is not object
// storage holds no namespace, so it is another one. An error -- no
// namespacer wired, a root that no longer resolves -- means it cannot be
// told.
func (m *Manager) sameObjectStorageNamespace(dropped, live DatabaseConfig) (bool, error) {
	droppedKey, err := objectStorageNamespace(m.factory, dropped)
	if err != nil {
		return false, err
	}
	if live.Backend != BackendObjstore || live.Objstore == nil {
		return false, nil
	}
	liveKey, err := objectStorageNamespace(m.factory, live)
	if err != nil {
		return false, err
	}
	return droppedKey == liveKey, nil
}

// createUndo removes what a failed Create made, and nothing it did not.
type createUndo struct {
	m        *Manager
	key      dbKey
	tenantID string
	name     string

	// cfg is the configuration the data backend opened under, as the new
	// incarnation: a claim give-back that fails records its release for
	// it (recordRelease).
	cfg DatabaseConfig

	// dirs are the directories this Create asked for and made itself, in the
	// order it made them (see mkdirAll), each with the identity its Mkdir
	// gave it: run removes a directory only through a handle proved to be
	// that one (removeMadeDir).
	dirs []madeDir

	// backends are the backends this Create opened.
	backends []Backend

	// objstore is the objstore store this Create opened, or nil: its bucket
	// objects are destroyed once the backends are closed.
	objstore *ObjstoreStore

	// barrier reports that this Create registered the database's barrier.
	barrier bool

	// catalog is the catalog this Create recorded the database in, or nil
	// while it has recorded nothing.
	catalog Catalog

	// incarnation is the incarnation of the record this Create made: the
	// undo removes that record and no other.
	incarnation string

	// generation is the number the catalog gave this Create
	// (DatabaseMeta.Generation), or 0 while it is not known: each store
	// root the Create makes is recorded under it (makeStoreRoot).
	generation uint64

	// unrecorded is a namespace claim release this Create could neither
	// make nor record (unrecordedRelease): run keeps the catalog record.
	unrecorded error

	// nsClaim is the object-storage namespace claim this Create took in
	// the catalog, or nil. run gives it back unless a provider release is
	// left pending (releasePending): the release that completes it, a drop
	// or retryNamespaceReleases, gives the claim back then.
	nsClaim *NamespaceClaim

	// releasePending reports a provider namespace release this Create
	// could not make and left to the ledger.
	releasePending bool
}

// mkdirAll creates path and remembers it when this call's own os.Mkdir made
// it, so undo removes that directory and nothing else. A missing ancestor is
// created but never recorded: the ancestors are a namespace other creates
// share -- the catalog's databases directory above all -- and the moment one
// exists a concurrent create of another name can put its own database in it,
// so removing it would remove that database too. The Mkdir is atomic, so
// which call made path is never a guess: a directory that already existed, by
// whoever's hand, is not this create's to remove.
func (u *createUndo) mkdirAll(path string) error {
	_, err := u.mkdirOwn(path)
	return err
}

// mkdirOwn is mkdirAll, reporting whether this call's own os.Mkdir made
// path: the only evidence that a directory is the create's.
func (u *createUndo) mkdirOwn(path string) (bool, error) {
	path = filepath.Clean(path)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return false, err
	}
	err := os.Mkdir(path, 0o750)
	if err == nil {
		// The identity is taken now, before anything else can stand at
		// the path; a directory whose identity cannot be read is still
		// the create's, but run proves nothing by it and keeps it.
		info, _ := os.Lstat(path)
		u.dirs = append(u.dirs, madeDir{path: path, info: info})
		return true, nil
	}
	if errors.Is(err, fs.ErrExist) {
		if info, statErr := os.Stat(path); statErr == nil && info.IsDir() {
			return false, nil
		}
	}
	return false, err
}

// destroyObjstore destroys the object store this create opened through
// its data directory alone, and only once that directory is proved the one
// this create's own Mkdir made (openMadeDir): the opener reads the prefix
// it deletes from the directory's marker and removes its local state, so a
// directory put at the path since -- the one an ownership refusal
// (noteStoreRoot) found there -- would name another store's objects. A
// data directory this create did not make, or one that is not that
// directory any more, is refused and nothing is destroyed: the objects are
// orphaned, never another store's deleted. One that is gone holds nothing
// to destroy.
func (u *createUndo) destroyObjstore(ctx context.Context) error {
	store := *u.objstore
	if strings.TrimSpace(store.DataDir) == "" {
		return u.m.objstore.Destroy(ctx, store)
	}
	want := filepath.Clean(store.DataDir)
	for _, d := range u.dirs {
		if d.path != want {
			continue
		}
		dir, err := openMadeDir(d)
		if err != nil || dir == nil {
			return err
		}
		store.Root = dir
		derr := u.m.objstore.Destroy(ctx, store)
		_ = dir.Close()
		return derr
	}
	return &StoreRootUnprovenError{Root: store.DataDir}
}

// run closes and removes everything the Create made, and returns cause, the
// error that failed the Create. When the Create recorded the database and
// the record cannot be removed, the record may outlive the rollback and
// still name the database's storage and barrier metadata, so the
// directories are kept for the drop that removes the record, as
// settleCatalog keeps them, and run returns *CatalogOrphanError wrapping
// cause.
// recordClaimRelease records the release a failed claim give-back (undoErr)
// could not make, for the incarnation this create opened as. A release
// that cannot be recorded leaves the catalog record as its only durable
// trace (unrecordedRelease).
func (u *createUndo) recordClaimRelease(undoErr error) {
	if _, err := u.m.recordRelease(u.key, u.cfg, u.cfg.Incarnation); err != nil {
		u.unrecordedRelease(undoErr, err)
	}
}

// unrecordedRelease notes a namespace claim this create could neither give
// back (undoErr) nor record for a retry (ledgerErr). The owner marker still
// reserves the namespace for this incarnation, so run keeps the catalog
// record -- the one durable record naming it, released by its drop -- and
// returns the cleanup failure rather than forgetting the incarnation.
func (u *createUndo) unrecordedRelease(undoErr, ledgerErr error) {
	u.m.logger.Warn("failed to record the namespace release of a failed create; its record is kept",
		slog.String("name", u.name), slog.Any("undo_error", undoErr), slog.Any("error", ledgerErr))
	u.unrecorded = errors.Join(u.unrecorded, undoErr, ledgerErr)
}

func (u *createUndo) run(ctx context.Context, cause error) error {
	for i := len(u.backends) - 1; i >= 0; i-- {
		// A backend whose open claimed its provider namespace (an
		// object-storage database) gives the claim back, so the failed
		// create reserves nothing. An owned open claims only a namespace
		// that held no object but the format marker, so ReleaseClaim
		// releases the namespace whole (ReleaseOwner), as the engine's
		// undoClaim does for an open that fails after its claim: what this
		// open wrote is reclaimed and its owner marker deleted. A namespace this open did not claim
		// (unowned, or already this owner's) is left as it was. A give-back
		// that fails leaves the namespace reserved by an incarnation with no
		// record, so its release is recorded for retryNamespaceReleases.
		if r, ok := u.backends[i].(backendReleaser); ok {
			if err := r.ReleaseClaim(); err != nil {
				u.releasePending = true
				u.recordClaimRelease(err)
			}
		}
		_ = u.backends[i].Close()
	}
	if u.objstore != nil && u.m.objstore != nil {
		// A store that cannot be destroyed leaves orphan objects only: they
		// are unreadable without the local state removed below.
		undoCtx, cancel := DropRollbackContext(ctx)
		if err := u.destroyObjstore(undoCtx); err != nil {
			u.m.logger.Warn("failed to destroy the object store of a database whose create failed",
				slog.String("name", u.name), slog.Any("error", err))
		}
		cancel()
	}
	if u.barrier && u.m.barrierMgr != nil {
		_ = u.m.barrierMgr.RemoveBarrier(u.name, u.tenantID)
	}
	if u.nsClaim != nil && !u.releasePending {
		// Given back before the record is removed, so the claim never
		// outlives both; a claim left by a failure here is stale once the
		// record is gone, and the next create on the namespace takes it.
		undoCtx, cancel := DropRollbackContext(ctx)
		if err := u.catalog.ReleaseNamespace(undoCtx, *u.nsClaim); err != nil {
			u.m.warnNamespaceClaimKept(DatabaseConfig{TenantID: u.tenantID, Name: u.name}, err)
		}
		cancel()
	}
	if u.catalog != nil && u.unrecorded != nil {
		// A claim neither given back nor recorded: the record stays, with
		// the directories, until a drop releases the namespace.
		return &CatalogOrphanError{Name: u.name, TenantID: u.tenantID, Err: cause, Cleanup: u.unrecorded}
	}
	if u.catalog != nil {
		// The create may have failed because ctx ended; the record it made
		// is removed regardless, within the rollback bound.
		undoCtx, cancel := DropRollbackContext(ctx)
		err := u.catalog.Delete(undoCtx, u.tenantID, u.name, u.incarnation, "")
		cancel()
		var notFound *NotFoundError
		if errors.As(err, &notFound) {
			// The record of this incarnation is gone: a drop reclaimed it,
			// and a successor that re-created the name may now own the
			// directories, so they are left in place.
			return cause
		}
		if err != nil {
			return &CatalogOrphanError{Name: u.name, TenantID: u.tenantID, Err: cause, Cleanup: err}
		}
	}
	self := keyFor(u.tenantID, u.name)
	// The ownership checks read the catalog within the rollback bound, not
	// under the create's context, which may be what ended.
	dirCtx, cancelDirs := DropRollbackContext(ctx)
	defer cancelDirs()
	for i := len(u.dirs) - 1; i >= 0; i-- {
		// A directory this create made may since hold another database's
		// store: an in-flight create of another name, a registered database
		// or a catalog record under it keeps it, and so does a check that
		// could not tell.
		d := u.dirs[i]
		if u.m != nil && u.m.ownedByAnother(dirCtx, self, d.path) {
			u.m.logger.Warn("create rollback kept a directory another database owns",
				"database", u.name, "dir", d.path)
			continue
		}
		// Only the directory this create's Mkdir made, through a handle
		// proved to be it: a directory put at the path since -- the one
		// an ownership refusal (noteStoreRoot) found there -- keeps
		// everything it holds (invariants D1 and D4, docs/plans/923.md).
		if err := removeMadeDir(d); err != nil && u.m != nil {
			u.m.logger.Warn("create rollback kept a directory it could not prove its own",
				"database", u.name, "dir", d.path, "error", err)
		}
	}
	return cause
}

// settleCatalog resolves a catalog create whose outcome is indeterminate
// (see createOutcomeUnknown): the write may have committed though the
// create was told it failed, so the record is read back and, when it is
// this create's own, removed before the rest of the create is rolled back.
// Rolling back without it would leave a record with no database behind it,
// and every later create or open of the name would refuse.
//
// Only this create's incarnation is removed, by a delete conditional on it:
// a record another node created meanwhile is left alone. A record with an
// empty incarnation cannot be told apart from another create's, so it is
// not removed either. On any failure to settle it returns
// *CatalogOrphanError, and the caller keeps its local directories.
func (u *createUndo) settleCatalog(ctx context.Context, cat Catalog, incarnation string, writeErr error) error {
	// The write may have failed because ctx ended; the read-back and the
	// delete get the rollback bound regardless.
	settleCtx, cancel := DropRollbackContext(ctx)
	defer cancel()
	orphan := func(cleanup error) error {
		return &CatalogOrphanError{Name: u.name, TenantID: u.tenantID, Err: writeErr, Cleanup: cleanup}
	}
	meta, err := cat.Get(settleCtx, u.tenantID, u.name)
	var notFound *NotFoundError
	switch {
	case errors.As(err, &notFound):
		return nil
	case err != nil:
		return orphan(err)
	case meta.Incarnation != incarnation:
		return nil
	case incarnation == "":
		return orphan(nil)
	}
	if err := cat.Delete(settleCtx, u.tenantID, u.name, incarnation, ""); err != nil && !errors.As(err, &notFound) {
		return orphan(err)
	}
	return nil
}

// createOutcomeUnknown reports whether a failed catalog create may still
// have committed: its write reached the store and then failed in a way that
// leaves the outcome open -- a Raft proposal delivered before leadership
// moved or its wait timed out (quicraft.MaybeApplied), or the caller's
// context ending while the write was in flight. A refusal such as
// *AlreadyExistsError, or a failure before the write, is determinate.
func createOutcomeUnknown(err error) bool {
	var write *CatalogWriteError
	if !errors.As(err, &write) {
		return false
	}
	var unknown *batchOutcomeUnknownError
	return errors.As(err, &unknown) ||
		quicraft.MaybeApplied(err) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled)
}
