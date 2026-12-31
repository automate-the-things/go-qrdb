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

package server

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// The tenant epoch scan: which key epochs of a tenant's barrier does this node
// still need?
//
// seal.StorageBarrier.RetireUnreferencedEpochs drops every old key that
// nothing names, so a place the scan misses loses its data. The scan is
// therefore built to fail: anything it cannot read, does not recognize, or
// finds in the middle of a change is an error, and an error retires nothing.
// Naming an epoch that is no longer needed only keeps a key longer.
//
// Ciphertext under a tenant's barrier is in one of these places, and each has
// a source:
//
//   - the write-ahead log of the tenant's own Host (hostWAL);
//   - the dedicated write-ahead logs of its raft shards (raftWALs);
//   - those shards' snapshots, wherever their logs say they are
//     (raftSnapshots);
//   - a standalone home kept in memory (homeRecords);
//   - files: state machines, the tenant Host's snapshots, a standalone home
//     and local database stores (files).
//
// Values in the barrier's own backend are read by RetireUnreferencedEpochs.
//
// Nothing calls the scan yet.

// Why the scan refuses a tenant. Each means no epoch may be retired now.
var (
	errEpochScanBarrier   = errors.New("the tenant has no unsealed, software-keyed barrier")
	errEpochScanMoving    = errors.New("the tenant is moving to another volume")
	errEpochScanMigrating = errors.New("the tenant's encryption is being migrated")
	errEpochScanRemote    = errors.New("the tenant keeps data in an object store, which the scan does not read")
	errEpochScanUnwired   = errors.New("the node has not said where the tenant's stores are")
	errEpochScanChanged   = errors.New("the tenant's stores changed during the scan")
	errEpochScanUnstarted = errors.New("a raft shard of the tenant is not running")
	errEpochScanUnknown   = errors.New("not a file the scan can attribute to a key")
	errEpochScanUnsettled = errors.New("files kept changing during the scan")
)

// epochScanMaxPasses bounds how often the file source lists a directory tree
// that keeps changing before it gives up.
const epochScanMaxPasses = 10

// barrierStoreDir is the directory, under a tenant's data root, of the store
// that is its barrier's own backend.
const barrierStoreDir = "barrier"

// tenantDatabasePlace is one database of a tenant with a store on this node.
type tenantDatabasePlace struct {
	name    string
	backend database.BackendType
	dataDir string
}

// tenantDatabaseLister returns every database of a tenant that this node holds
// a store of, the tenant's home group included.
type tenantDatabaseLister func(ctx context.Context, tenantID string) ([]tenantDatabasePlace, error)

// homeEpochPlacer is the part of a standalone node's home stores the scan
// reads (lifecycle.LocalTenantHomes).
type homeEpochPlacer interface {
	// HomeEpochPlace returns the directory of the tenant's home, empty when it
	// has none, and the encrypted records of a home kept in memory. remote
	// reports a home whose tables are in an object store.
	HomeEpochPlace(tenantID string) (dir string, records []byte, remote bool, err error)
}

// tenantEpochScan is one scan: the stores a tenant had when it began.
type tenantEpochScan struct {
	registry *TenantHostRegistry
	tenantID string
	barrier  *seal.StorageBarrier
	host     *tenantHost // nil when the tenant's Host is not running
	factory  *RaftBackendFactory
	shards   []*raftShard
	records  []byte   // a memory home's encrypted records
	roots    []string // directories the file source reads
}

// tenantEpochSources returns the sources that together name every epoch of
// tenantID's barrier this node still needs. The first and last of them check
// that nothing is moving, migrating, starting or stopping, so they must run in
// the order returned.
func (r *TenantHostRegistry) tenantEpochSources(ctx context.Context, tenantID string, databases tenantDatabaseLister) ([]seal.EpochSource, error) {
	s, err := r.newTenantEpochScan(ctx, tenantID, databases)
	if err != nil {
		return nil, &TenantHostError{TenantID: tenantID, Op: "epoch-scan", Err: err}
	}
	return []seal.EpochSource{
		s.unchanged,
		s.hostWAL,
		s.raftWALs,
		s.raftSnapshots,
		s.homeRecords,
		s.files,
		s.unchanged,
	}, nil
}

func (r *TenantHostRegistry) newTenantEpochScan(ctx context.Context, tenantID string, databases tenantDatabaseLister) (*tenantEpochScan, error) {
	factory := r.raftShards.Load()
	r.localHomesMu.Lock()
	homes := r.localHomes
	r.localHomesMu.Unlock()
	if r.barrierReg == nil || r.tenants == nil || databases == nil || (factory == nil && homes == nil) {
		return nil, errEpochScanUnwired
	}

	tb, err := r.barrierReg.GetTenant(tenantID)
	if err != nil {
		return nil, err
	}
	s := &tenantEpochScan{registry: r, tenantID: tenantID, barrier: tb.Barrier(), factory: factory}
	if err := s.held(ctx); err != nil {
		return nil, err
	}
	s.host = r.startedTenantHost(tenantID)
	if s.shards, err = factory.settledShards(tenantID); err != nil {
		return nil, err
	}
	for _, rs := range s.shards {
		s.roots = append(s.roots, rs.dataDir)
	}

	var unplaced *volume.AssignmentNotFoundError
	switch root, rerr := r.tenants.dataRootOf(ctx, tenantID); {
	case errors.As(rerr, &unplaced):
		// Not on a volume pool: its stores are the ones listed below.
	case rerr != nil:
		return nil, rerr
	case root == "":
		return nil, ErrTenantDataRootUnset
	default:
		s.roots = append(s.roots, root)
	}
	if s.host != nil {
		s.roots = append(s.roots, s.host.dataRoot)
	}

	if err := s.addDatabases(ctx, databases); err != nil {
		return nil, err
	}
	if err := s.addHome(homes); err != nil {
		return nil, err
	}
	s.roots = outermostDirs(s.roots)
	return s, nil
}

// addDatabases adds the directories of the tenant's local databases, and
// refuses one whose ciphertext the scan would not reach.
func (s *tenantEpochScan) addDatabases(ctx context.Context, databases tenantDatabaseLister) error {
	places, err := databases(ctx, s.tenantID)
	if err != nil {
		return err
	}
	for _, p := range places {
		switch p.backend {
		case database.BackendRaft:
			if !slices.ContainsFunc(s.shards, func(rs *raftShard) bool { return rs.database == p.name }) {
				return fmt.Errorf("database %q: %w", p.name, errEpochScanUnstarted)
			}
		case database.BackendPebble, database.BackendFile:
			if p.dataDir == "" {
				return fmt.Errorf("database %q: %w", p.name, errEpochScanUnwired)
			}
			s.roots = append(s.roots, p.dataDir)
		case database.BackendMemory:
			// Its records are never encrypted under the tenant's key.
		case database.BackendObjstore:
			return fmt.Errorf("database %q: %w", p.name, errEpochScanRemote)
		default:
			return fmt.Errorf("database %q: backend %q: %w", p.name, p.backend, errEpochScanUnknown)
		}
	}
	return nil
}

// addHome adds the tenant's standalone home. A node without standalone homes
// runs the home as a raft shard.
func (s *tenantEpochScan) addHome(homes LocalHomeHolder) error {
	if homes == nil {
		return nil
	}
	placer, ok := homes.(homeEpochPlacer)
	if !ok {
		return errEpochScanUnwired
	}
	dir, records, remote, err := placer.HomeEpochPlace(s.tenantID)
	if err != nil {
		return err
	}
	if remote {
		return errEpochScanRemote
	}
	s.records = records
	if dir != "" {
		s.roots = append(s.roots, dir)
	}
	return nil
}

// held returns why the tenant's epochs must all be kept for now, or nil.
func (s *tenantEpochScan) held(ctx context.Context) error {
	r := s.registry
	if s.barrier == nil || s.barrier.IsSealed() {
		return errEpochScanBarrier
	}
	if eb := s.barrier.EpochBarrier(); eb.IsHardwareMode() || eb.IsPlaintextMode() {
		return errEpochScanBarrier
	}
	if h := r.moveHold.Load(); h != nil && h.hold.HoldsTenant(s.tenantID) {
		return errEpochScanMoving
	}
	if _, migrating := r.migrating.Load(s.tenantID); migrating {
		return errEpochScanMigrating
	}
	if _, retained := r.retainedHomes.Load(s.tenantID); retained {
		return errEpochScanMigrating
	}
	journal, err := s.barrier.LoadMigrationJournal(ctx)
	if err != nil {
		return err
	}
	if journal != nil && (!journal.Terminal() || journal.StagingOutstanding()) {
		return errEpochScanMigrating
	}
	return nil
}

// unchanged is the source that names no epoch: it fails when the tenant is
// held, or when a store has started or stopped since the scan began.
func (s *tenantEpochScan) unchanged(ctx context.Context, _ func(uint64)) error {
	if err := s.held(ctx); err != nil {
		return err
	}
	tb, err := s.registry.barrierReg.GetTenant(s.tenantID)
	if err != nil {
		return err
	}
	if tb.Barrier() != s.barrier || s.registry.startedTenantHost(s.tenantID) != s.host {
		return errEpochScanChanged
	}
	return s.sameShards()
}

// sameShards fails unless the tenant's running shards are still the scan's.
func (s *tenantEpochScan) sameShards() error {
	shards, err := s.factory.settledShards(s.tenantID)
	if err != nil {
		return err
	}
	if !slices.Equal(shards, s.shards) {
		return errEpochScanChanged
	}
	return nil
}

// startedTenantHost returns tenantID's running Host, or nil.
func (r *TenantHostRegistry) startedTenantHost(tenantID string) *tenantHost {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hosts[tenantID]
}

// settledShards returns tenantID's running shards in shard order. It fails
// while one is starting, is stopped for a restore, or is being migrated.
func (f *RaftBackendFactory) settledShards(tenantID string) ([]*raftShard, error) {
	if f == nil {
		return nil, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, migrating := f.migrating.Load(tenantID); migrating {
		return nil, errEpochScanMigrating
	}
	for key := range f.starting {
		if key.tenantID == tenantID {
			return nil, errEpochScanChanged
		}
	}
	for _, key := range f.pendingRestore {
		if key.tenantID == tenantID {
			return nil, errEpochScanChanged
		}
	}
	var shards []*raftShard
	for key, rs := range f.shards {
		if key.tenantID == tenantID {
			shards = append(shards, rs)
		}
	}
	slices.SortFunc(shards, func(a, b *raftShard) int { return strings.Compare(a.database, b.database) })
	return shards, nil
}

// hostWAL names every epoch from the oldest one the tenant Host's write-ahead
// log still holds a record under.
func (s *tenantEpochScan) hostWAL(_ context.Context, needed func(uint64)) error {
	if s.host == nil {
		return nil
	}
	wal, ok := s.host.logDB.(logdb.EpochAwareLogDB)
	if !ok {
		return fmt.Errorf("tenant host write-ahead log: %w", errEpochScanUnknown)
	}
	floor, err := wal.MinLiveEpoch()
	if err != nil {
		return fmt.Errorf("tenant host write-ahead log: %w", err)
	}
	s.needFrom(floor, needed)
	return nil
}

// raftWALs does the same for the dedicated logs of the tenant's raft shards. A
// shard without one writes to the shared log, under the system barrier.
func (s *tenantEpochScan) raftWALs(_ context.Context, needed func(uint64)) error {
	if !slices.ContainsFunc(s.shards, func(rs *raftShard) bool { return rs.dedicatedWAL != nil }) {
		return nil
	}
	if s.factory.walMux == nil {
		return fmt.Errorf("raft write-ahead log: %w", errEpochScanUnwired)
	}
	floor, known, err := s.factory.walMux.MinLiveEpochForBarrier(s.barrier.EpochBarrier())
	if err != nil {
		return fmt.Errorf("raft write-ahead log: %w", err)
	}
	if !known {
		return fmt.Errorf("raft write-ahead log: %w", errEpochScanUnknown)
	}
	s.needFrom(floor, needed)
	// The answer covers the logs registered when it was asked. A shard is
	// forgotten before its log is, so the same shards mean the same logs.
	return s.sameShards()
}

// needFrom names every epoch from floor to the current one. A floor of 0 means
// the log holds nothing encrypted.
func (s *tenantEpochScan) needFrom(floor uint64, needed func(uint64)) {
	if floor == 0 {
		return
	}
	for epoch := floor; epoch <= s.barrier.EpochBarrier().CurrentEpoch(); epoch++ {
		needed(epoch)
	}
}

// raftSnapshots names the epochs in every snapshot of the tenant's raft
// shards. A shard's log records where its latest snapshot is; the others are
// beside it. That is normally inside the shard's own directory, and may be in
// the shared Host's.
func (s *tenantEpochScan) raftSnapshots(ctx context.Context, needed func(uint64)) error {
	var dirs []string
	for _, rs := range s.shards {
		if s.factory.walMux == nil {
			return fmt.Errorf("snapshots of raft shard %d: %w", rs.shardID, errEpochScanUnwired)
		}
		snap, err := s.factory.walMux.GetSnapshot(rs.shardID, rs.replicaID)
		if errors.Is(err, logdb.ErrNoSnapshot) {
			continue
		}
		if err != nil {
			return fmt.Errorf("snapshots of raft shard %d: %w", rs.shardID, err)
		}
		if !isSnapshotDir(filepath.Base(snap.Filepath)) {
			return fmt.Errorf("snapshot %s of raft shard %d: %w", snap.Filepath, rs.shardID, errEpochScanUnknown)
		}
		dirs = append(dirs, filepath.Dir(snap.Filepath))
	}
	return s.scanDirs(ctx, dirs, needed)
}

// homeRecords names the epoch of a memory home's records, one ciphertext.
func (s *tenantEpochScan) homeRecords(_ context.Context, needed func(uint64)) error {
	if s.records == nil {
		return nil
	}
	if len(s.records) < epochPrefixSize {
		return fmt.Errorf("memory home: %w", errEpochScanUnknown)
	}
	needed(binary.BigEndian.Uint64(s.records))
	return nil
}

// files names the epoch of every file under the tenant's directories.
func (s *tenantEpochScan) files(ctx context.Context, needed func(uint64)) error {
	return s.scanDirs(ctx, s.roots, needed)
}

// scanDirs reads every file under dirs. The stores there are in use, so files
// come, go and are renamed meanwhile: it lists the trees again until a pass
// meets no file it has not read and loses none it listed.
func (s *tenantEpochScan) scanDirs(ctx context.Context, dirs []string, needed func(uint64)) error {
	read := make(map[string]fs.FileInfo)
	for range epochScanMaxPasses {
		settled := true
		for _, dir := range dirs {
			// The top directory is one the tenant is recorded to have.
			if _, err := os.Lstat(dir); err != nil {
				return err
			}
			same, err := s.scanTree(ctx, dir, read, needed)
			if err != nil {
				return err
			}
			settled = settled && same
		}
		if settled {
			return nil
		}
	}
	return errEpochScanUnsettled
}

// scanTree makes one pass over dir, reading the files not yet in read. It
// reports whether the pass found nothing new and nothing missing.
func (s *tenantEpochScan) scanTree(ctx context.Context, dir string, read map[string]fs.FileInfo, needed func(uint64)) (settled bool, err error) {
	settled = true
	err = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, fs.ErrNotExist) {
			settled = false
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return s.checkDir(path)
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			settled = false
			return nil
		}
		if err != nil {
			return err
		}
		if prior, ok := read[path]; ok && os.SameFile(prior, info) {
			return nil
		}
		settled = false
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s: %w", path, errEpochScanUnknown)
		}
		if s.isHostIdentity(path) {
			read[path] = info
			return nil
		}
		switch err := scanFile(path, needed); {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return fmt.Errorf("%s: %w", path, err)
		}
		read[path] = info
		return nil
	})
	return settled, err
}

// checkDir decides whether the walk enters the directory path. It skips the
// stores other sources read, and refuses one whose files belong to a shard
// that is not running or are the half-written work of another operation.
func (s *tenantEpochScan) checkDir(path string) error {
	name := filepath.Base(path)
	if s.readElsewhere(path) {
		return filepath.SkipDir
	}
	if strings.HasPrefix(name, ".") || strings.Contains(name, database.KeyedDirSuffix) || strings.HasSuffix(name, database.BackupDirSuffix) {
		return fmt.Errorf("%s: %w", path, errEpochScanUnknown)
	}
	if number, ok := strings.CutPrefix(name, "shard-"); ok && !s.ownsShardDir(path) {
		if _, err := strconv.ParseUint(number, 10, 64); err == nil {
			return fmt.Errorf("%s: %w", path, errEpochScanUnstarted)
		}
	}
	return nil
}

// readElsewhere reports whether path is a running write-ahead log, or the
// store that is the barrier's own backend.
func (s *tenantEpochScan) readElsewhere(path string) bool {
	if s.host != nil && path == filepath.Join(s.host.dataRoot, "databases", database.TenantHostWALDirName) {
		return true
	}
	if slices.ContainsFunc(s.shards, func(rs *raftShard) bool {
		return rs.dedicatedWAL != nil && path == filepath.Join(rs.dataDir, dedicatedWALSubdir)
	}) {
		return true
	}
	return filepath.Base(path) == barrierStoreDir && slices.Contains(s.roots, filepath.Dir(path))
}

// ownsShardDir reports whether path belongs to a running shard: its state
// directory, or the one of the same name inside it that go-quicraft keeps the
// shard's snapshots in.
func (s *tenantEpochScan) ownsShardDir(path string) bool {
	name := filepath.Base(path)
	if s.host != nil && name == fmt.Sprintf("shard-%d", shard.ShardKV) {
		state := filepath.Join(s.nodeHostDir(), "snapshots", name)
		if path == state || path == filepath.Join(state, name) {
			return true
		}
	}
	return slices.ContainsFunc(s.shards, func(rs *raftShard) bool {
		if name != fmt.Sprintf("shard-%d", rs.shardID) {
			return false
		}
		state := filepath.Join(rs.dataDir, name)
		return path == state || path == filepath.Join(state, name)
	})
}

// nodeHostDir returns the directory go-quicraft runs the tenant's Host in.
func (s *tenantEpochScan) nodeHostDir() string {
	return filepath.Join(s.host.dataRoot, "databases", database.TenantHostNodeHostDirName)
}

// hostIdentityFiles are the files go-quicraft keeps in the directory of a Host
// to identify and lock it. It writes them in plaintext.
var hostIdentityFiles = []string{"host.id", "host.identity", "host.lock"}

// isHostIdentity reports whether path is one of the running tenant Host's
// identity files.
func (s *tenantEpochScan) isHostIdentity(path string) bool {
	return s.host != nil && filepath.Dir(path) == s.nodeHostDir() && slices.Contains(hostIdentityFiles, filepath.Base(path))
}

// epochPrefixSize is the length of the key epoch that begins a ciphertext, and
// frameLengthSize that of the length before each frame of a snapshot.
const (
	epochPrefixSize = 8
	frameLengthSize = 4
)

// scanFile names the epochs of the file at path. An empty file holds nothing:
// a store creates a file before it writes the header.
func scanFile(path string, needed func(uint64)) (err error) {
	inSnapshot := isSnapshotDir(filepath.Base(filepath.Dir(path)))
	if inSnapshot && filepath.Base(path) == snapshotMetaFile {
		return nil // plaintext: an index, a term and a checksum
	}
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()

	r := bufio.NewReader(f)
	if _, perr := r.Peek(1); errors.Is(perr, io.EOF) {
		return nil
	}
	if inSnapshot && filepath.Base(path) == database.SnapshotDataFile {
		return scanSnapshotFrames(r, needed)
	}
	epoch, err := encfs.HeaderEpoch(r)
	if err != nil {
		return errors.Join(errEpochScanUnknown, err)
	}
	needed(epoch)
	return nil
}

// snapshotMetaFile is the file go-quicraft describes a snapshot in.
const snapshotMetaFile = "snapshot.meta"

// isSnapshotDir reports whether name is a finished go-quicraft snapshot's.
func isSnapshotDir(name string) bool {
	index, ok := strings.CutPrefix(name, "snapshot-")
	if !ok {
		return false
	}
	_, err := strconv.ParseUint(index, 10, 64)
	return err == nil
}

// scanSnapshotFrames names the epoch of every frame of a snapshot. A snapshot
// taken across a rotation holds more than one. Each frame is its length, 4
// bytes little-endian, and one ciphertext.
func scanSnapshotFrames(r *bufio.Reader, needed func(uint64)) error {
	for {
		var length [frameLengthSize]byte
		if _, err := io.ReadFull(r, length[:]); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return errors.Join(errEpochScanUnknown, err)
		}
		size := int64(binary.LittleEndian.Uint32(length[:]))
		if size < epochPrefixSize {
			return fmt.Errorf("snapshot frame of %d bytes: %w", size, errEpochScanUnknown)
		}
		var epoch [epochPrefixSize]byte
		if _, err := io.ReadFull(r, epoch[:]); err != nil {
			return errors.Join(errEpochScanUnknown, err)
		}
		if _, err := io.CopyN(io.Discard, r, size-epochPrefixSize); err != nil {
			return errors.Join(errEpochScanUnknown, err)
		}
		needed(binary.BigEndian.Uint64(epoch[:]))
	}
}

// outermostDirs cleans dirs and drops each one that is inside another.
func outermostDirs(dirs []string) []string {
	var out []string
	cleaned := make([]string, 0, len(dirs))
	for _, dir := range dirs {
		cleaned = append(cleaned, filepath.Clean(dir))
	}
	slices.Sort(cleaned)
	for _, dir := range slices.Compact(cleaned) {
		if !slices.ContainsFunc(out, func(outer string) bool {
			_, under := pathUnder(dir, outer)
			return under
		}) {
			out = append(out, dir)
		}
	}
	return out
}
