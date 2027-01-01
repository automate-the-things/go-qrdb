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
	"syscall"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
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
//   - the snapshots of the shards with a dedicated log, wherever their logs
//     say they are (raftSnapshots); the system barrier encrypts the others;
//   - a standalone home kept in memory (homeRecords);
//   - files: state machines, the tenant Host's snapshots, a standalone home,
//     and local database stores with the logs they keep elsewhere (files).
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
	errEpochScanUnstarted = errors.New("a raft host or shard of the tenant is not running")
	errEpochScanUnknown   = errors.New("not a file the scan can attribute to a key")
	errEpochScanUnsettled = errors.New("files kept changing during the scan")
)

// epochScanMaxPasses bounds how often the file source lists a directory tree
// that keeps changing before it gives up.
const epochScanMaxPasses = 10

// barrierStoreDir is the directory, under a tenant's data root, of the store
// that is its barrier's own backend.
const barrierStoreDir = "barrier"

// tenantDatabasePlace is one database of a tenant with a store on this node, as
// its storage binding (database.Binding) places it.
type tenantDatabasePlace struct {
	name    string
	backend database.BackendType
	// dataDir is the binding's DataRoot. A Pebble or file database has one.
	dataDir string
	// walDir is the directory a Pebble database writes its log to: the one
	// database.BindingWALDirResolver names, or dataDir when the log is kept
	// with the store. Empty means nobody asked, and the scan refuses.
	walDir string
	// raftHost is the Host a raft database's group runs on (RaftBinding.Host).
	raftHost database.RaftHostScope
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
	roots    []string // directories the file source reads, none inside another
	// required are the directories the tenant is recorded to have. Each is a
	// root or inside one, and a scan that did not list it is not complete.
	required []string

	fileStores []string // directories, under roots, of the file backend's stores

	// beforeOpen, when set, runs before each file is opened. A test seam only:
	// nil in production.
	beforeOpen func(path string)

	// beforeList does the same once a directory is recorded and before its
	// entries are read.
	beforeList func(path string)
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
	s.required = cleanDirs(slices.Concat(s.roots, s.required))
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
		if err := s.addDatabase(p); err != nil {
			return fmt.Errorf("database %q: %w", p.name, err)
		}
	}
	return nil
}

func (s *tenantEpochScan) addDatabase(p tenantDatabasePlace) error {
	switch p.backend {
	case database.BackendRaft:
		return s.raftDatabaseRuns(p)
	case database.BackendPebble:
		if p.dataDir == "" || p.walDir == "" {
			return errEpochScanUnwired
		}
		s.roots = append(s.roots, p.dataDir, p.walDir)
		_, err := s.requireStore(p.dataDir, p.backend)
		return err
	case database.BackendFile:
		if p.dataDir == "" {
			return errEpochScanUnwired
		}
		s.roots = append(s.roots, p.dataDir)
		dir, err := s.requireStore(p.dataDir, p.backend)
		if err != nil {
			return err
		}
		s.fileStores = append(s.fileStores, dir)
	case database.BackendMemory:
		// Its records are never encrypted under the tenant's key.
	case database.BackendObjstore:
		return errEpochScanRemote
	default:
		return fmt.Errorf("backend %q: %w", p.backend, errEpochScanUnknown)
	}
	return nil
}

// requireStore adds to the required directories the one under dataDir that a
// store of backend is opened in, and returns it. An existing dataDir without it
// has lost its store, so what the store held is not known.
func (s *tenantEpochScan) requireStore(dataDir string, backend database.BackendType) (string, error) {
	for _, root := range nodestore.Roots {
		if root.Backend == backend {
			dir := filepath.Join(dataDir, root.Dir)
			s.required = append(s.required, dir)
			return dir, nil
		}
	}
	return "", fmt.Errorf("backend %q: %w", backend, errEpochScanUnknown)
}

// raftDatabaseRuns fails unless the raft group that holds database p runs on
// this node, so that the sources of its Host or its shard cover it: a
// volume-isolated tenant's databases are on the tenant's own Host, any other's
// on a shard of their own.
func (s *tenantEpochScan) raftDatabaseRuns(p tenantDatabasePlace) error {
	runs := false
	switch p.raftHost {
	case database.RaftHostTenant:
		runs = s.host != nil
	case database.RaftHostSystem:
		runs = slices.ContainsFunc(s.shards, func(rs *raftShard) bool { return rs.database == p.name })
	case "":
		return errEpochScanUnwired
	default:
		return fmt.Errorf("raft host %q: %w", p.raftHost, errEpochScanUnknown)
	}
	if !runs {
		return errEpochScanUnstarted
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
	if dir == "" {
		return nil
	}
	s.roots = append(s.roots, dir)
	// A home that keeps files keeps them in a Pebble store.
	_, err = s.requireStore(dir, database.BackendPebble)
	return err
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

// raftSnapshots names the epochs in every snapshot that the tenant's barrier
// encrypts: those of its raft shards with a dedicated log. A shard's log records where its latest snapshot is; the others are
// beside it. That is normally inside the shard's own directory, and may be in
// the shared Host's.
func (s *tenantEpochScan) raftSnapshots(ctx context.Context, needed func(uint64)) error {
	var dirs []string
	for _, rs := range s.shards {
		if s.factory.walMux == nil {
			return fmt.Errorf("snapshots of raft shard %d: %w", rs.shardID, errEpochScanUnwired)
		}
		// The barrier that encrypts a shard's log encrypts its snapshots.
		owner := s.factory.walMux.BarrierForShard(rs.shardID)
		if owner == nil && rs.dedicatedWAL == nil {
			continue // the shared log's: the system barrier
		}
		if owner != s.barrier.EpochBarrier() {
			return fmt.Errorf("snapshots of raft shard %d: %w", rs.shardID, errEpochScanChanged)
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
	return s.scanDirs(ctx, dirs, nil, needed)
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
	return s.scanDirs(ctx, s.roots, s.required, needed)
}

// listedDir is a directory as it was just before a pass listed it.
type listedDir struct {
	info fs.FileInfo
	at   time.Time
}

// A directory's modification time shows a change only once the file system's
// clock has ticked since the change before it. The clock ticks at least every
// dirClockTick, or every dirClockCoarseTick where times are whole seconds.
const (
	dirClockTick       = 50 * time.Millisecond
	dirClockCoarseTick = 2*time.Second + dirClockTick
)

// tooRecent returns how long to wait until a listing of d proves something: 0
// when any change made after it gives the directory another modification time.
func (d listedDir) tooRecent() time.Duration {
	tick := dirClockTick
	if d.info.ModTime().Nanosecond() == 0 {
		tick = dirClockCoarseTick
	}
	return min(max(tick-d.at.Sub(d.info.ModTime()), 0), tick)
}

// sameSinceListed reports whether every listed directory is still as it was, so
// that no file was renamed from one the pass had yet to list into one it had
// left. When their times cannot tell, it returns how long to wait before the
// next pass.
func sameSinceListed(listed map[string]listedDir) (same bool, wait time.Duration, err error) {
	for path, dir := range listed {
		now, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			return false, 0, nil
		}
		if err != nil {
			return false, 0, err
		}
		if !os.SameFile(dir.info, now) || !now.ModTime().Equal(dir.info.ModTime()) {
			return false, 0, nil
		}
		wait = max(wait, dir.tooRecent())
	}
	return wait == 0, wait, nil
}

// waitDirClock waits for d, or until ctx ends.
func waitDirClock(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// scanDirs reads every file under dirs. The stores there are in use, so files
// come, go and are renamed meanwhile: it lists the trees again until a pass
// meets no file it has not read, loses none it listed, and leaves every
// directory as it was before the pass listed it. That pass must have listed
// every directory in required too: a missing one inside another is no change.
func (s *tenantEpochScan) scanDirs(ctx context.Context, dirs, required []string, needed func(uint64)) error {
	read := make(map[string]fs.FileInfo)
	for range epochScanMaxPasses {
		settled := true
		listed := make(map[string]listedDir)
		for _, dir := range dirs {
			// The top directory is one the tenant is recorded to have.
			if _, err := os.Lstat(dir); err != nil {
				return err
			}
			same, err := s.scanTree(ctx, dir, read, listed, needed)
			if err != nil {
				return err
			}
			settled = settled && same
		}
		if !settled {
			continue
		}
		same, wait, err := sameSinceListed(listed)
		if err != nil {
			return err
		}
		if same {
			return allListed(required, listed)
		}
		if err := waitDirClock(ctx, wait); err != nil {
			return err
		}
	}
	return errEpochScanUnsettled
}

// allListed fails unless every directory in required was listed.
func allListed(required []string, listed map[string]listedDir) error {
	for _, dir := range required {
		if _, ok := listed[dir]; ok {
			continue
		}
		if _, err := os.Lstat(dir); err != nil {
			return err
		}
		return fmt.Errorf("%s was not listed: %w", dir, errEpochScanUnknown)
	}
	return nil
}

// scanTree makes one pass over dir, reading the files not yet in read and
// adding each directory it enters to listed. It reports whether the pass found
// nothing new and nothing missing.
func (s *tenantEpochScan) scanTree(ctx context.Context, dir string, read map[string]fs.FileInfo, listed map[string]listedDir, needed func(uint64)) (settled bool, err error) {
	w := &epochWalk{scan: s, read: read, listed: listed, needed: needed, settled: true}
	err = w.visit(ctx, hostPlace{}, dir, dir, false)
	return w.settled, err
}

// scanPlace is where the walk looks a name up: an *os.Root for the entries of a
// directory it has open, hostPlace for a top directory.
type scanPlace interface {
	Lstat(name string) (fs.FileInfo, error)
	Open(name string) (*os.File, error)
	OpenRoot(name string) (*os.Root, error)
}

// hostPlace looks up host paths.
type hostPlace struct{}

func (hostPlace) Lstat(name string) (fs.FileInfo, error) { return os.Lstat(name) }
func (hostPlace) Open(name string) (*os.File, error)     { return os.Open(filepath.Clean(name)) }
func (hostPlace) OpenRoot(name string) (*os.Root, error) { return os.OpenRoot(name) }

// epochWalk is one pass over one tree. It opens each directory once: what it
// records of a directory, the names it lists and the entries it opens all come
// from that one descriptor. So a directory moved aside during the pass, with
// another in its place, is still the one that is listed, and sameSinceListed
// compares the path with the directory the names came from.
type epochWalk struct {
	scan    *tenantEpochScan
	read    map[string]fs.FileInfo // files read and directories entered, by path
	listed  map[string]listedDir
	needed  func(uint64)
	settled bool // nothing new, nothing missing
}

// visit reads the file, or walks the directory, called name in place. path is
// its full path, which names it and is not resolved. listedAsDir says that its
// parent listed it as a directory.
func (w *epochWalk) visit(ctx context.Context, place scanPlace, name, path string, listedAsDir bool) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	info, err := place.Lstat(name)
	if err != nil {
		return w.missing(path, err)
	}
	if info.IsDir() {
		return w.enter(ctx, place, name, path, info)
	}
	prior, known := w.read[path]
	if listedAsDir || (known && prior.IsDir()) {
		return &fs.PathError{Op: "scan", Path: path, Err: syscall.ENOTDIR}
	}
	if known && os.SameFile(prior, info) {
		return nil
	}
	w.settled = false
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s: %w", path, errEpochScanUnknown)
	}
	return w.readFile(place, name, path, info)
}

// enter walks the directory called name in place, which is the one info
// describes.
func (w *epochWalk) enter(ctx context.Context, place scanPlace, name, path string, info fs.FileInfo) (err error) {
	if err := w.scan.checkDir(path); errors.Is(err, filepath.SkipDir) {
		return nil
	} else if err != nil {
		return err
	}
	root, err := place.OpenRoot(name)
	if err != nil {
		return w.missing(path, err)
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	entries, same, err := w.list(root, path, info)
	if err != nil {
		return w.missing(path, err)
	}
	if !same {
		w.settled = false
		return nil
	}
	for _, entry := range entries {
		if err := w.visit(ctx, root, entry.Name(), filepath.Join(path, entry.Name()), entry.IsDir()); err != nil {
			return err
		}
	}
	return nil
}

// list records the directory root holds and returns its entries in name order.
//
// It syncs the directory after it has read the entries. A store removes or
// replaces a file first and syncs the directory after that, so a file can be
// missing here, or another be in its place, while a power loss would still
// bring the old one back. The sync makes every such change the listing shows
// durable. That is early enough, because the shortened list of keys is stored
// only after every source has returned: a power loss before then brings back
// the old files and the old list. It is late enough too: a change made after
// the listing gives the directory another time, and the pass that counts is
// one that no directory changed in.
//
// It reports false when root is not the directory info describes: another was
// put in its place before it was opened.
func (w *epochWalk) list(root *os.Root, path string, info fs.FileInfo) (entries []fs.DirEntry, same bool, err error) {
	d, err := root.Open(".")
	if err != nil {
		return nil, false, err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	at := time.Now()
	opened, err := d.Stat()
	if err != nil {
		return nil, false, err
	}
	if !os.SameFile(info, opened) {
		return nil, false, nil
	}
	w.read[path] = opened
	w.listed[path] = listedDir{info: opened, at: at}
	if w.scan.beforeList != nil {
		w.scan.beforeList(path)
	}
	if entries, err = d.ReadDir(-1); err != nil {
		return nil, false, err
	}
	if err := fsync.SyncRoot(root, path); err != nil {
		return nil, false, err
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, true, nil
}

// readFile names the epochs of the file called name in place.
func (w *epochWalk) readFile(place scanPlace, name, path string, info fs.FileInfo) error {
	if w.scan.isHostIdentity(path) {
		w.read[path] = info
		return nil
	}
	scan := scanFile
	if w.scan.isFileStoreMarker(path) {
		scan = checkFileStoreMarker
	}
	if w.scan.beforeOpen != nil {
		w.scan.beforeOpen(path)
	}
	opened, err := scanOpened(place, name, path, scan, w.needed)
	if err != nil {
		return w.missing(path, err)
	}
	w.read[path] = opened
	return nil
}

// missing takes the error met at path. Something that has gone since it was
// listed is no failure, and the pass has to be made again.
func (w *epochWalk) missing(path string, err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		w.settled = false
		return nil
	}
	return fmt.Errorf("%s: %w", path, err)
}

// checkDir decides whether the walk enters the directory path. It skips the
// stores other sources read, and refuses one whose files belong to a shard
// that is not running or are the half-written work of another operation.
func (s *tenantEpochScan) checkDir(path string) error {
	name := filepath.Base(path)
	if s.readElsewhere(path) || s.holdsSystemSnapshots(path) {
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

// holdsSystemSnapshots reports whether path is where go-quicraft keeps the
// snapshots of a replica whose shard logs to the shared log: the system barrier
// encrypts those (see raftSnapshots).
func (s *tenantEpochScan) holdsSystemSnapshots(path string) bool {
	return strings.HasPrefix(filepath.Base(path), "replica-") && slices.ContainsFunc(s.shards, func(rs *raftShard) bool {
		name := fmt.Sprintf("shard-%d", rs.shardID)
		return rs.dedicatedWAL == nil && filepath.Dir(path) == filepath.Join(rs.dataDir, name, name)
	})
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

// isFileStoreMarker reports whether path is the format marker at the root of one
// of the tenant's file stores.
func (s *tenantEpochScan) isFileStoreMarker(path string) bool {
	return filepath.Base(path) == fileStoreMarker && slices.Contains(s.fileStores, filepath.Dir(path))
}

// scanOpened opens the file called name in place, reads it with scan, and
// returns the identity of the file it read. That is the open file's, not the
// name's: a rename may put another file there at any time. path is its full
// path, for scan to tell what kind of file it is.
func scanOpened(place scanPlace, name, path string, scan func(path string, file io.Reader, needed func(uint64)) error, needed func(uint64)) (info fs.FileInfo, err error) {
	f, err := place.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if info, err = f.Stat(); err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errEpochScanUnknown
	}
	return info, scan(path, f, needed)
}

// checkFileStoreMarker fails unless the marker file says that its store is
// encrypted, in the format the scan knows. It names no epoch.
func checkFileStoreMarker(_ string, file io.Reader, _ func(uint64)) error {
	content, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	if string(content) != fileStoreEncrypted {
		return fmt.Errorf("file store format %q: %w", content, errEpochScanUnknown)
	}
	return nil
}

// epochPrefixSize is the length of the key epoch that begins a ciphertext, and
// frameLengthSize that of the length before each frame of a snapshot.
const (
	epochPrefixSize = 8
	frameLengthSize = 4
)

// scanFile names the epochs of file, opened at path. An empty file holds nothing:
// a store creates a file before it writes the header. The data of a finished
// snapshot is the exception: go-quicraft writes none without content, so an
// empty one has lost what it held.
func scanFile(path string, file io.Reader, needed func(uint64)) error {
	inSnapshot := isSnapshotDir(filepath.Base(filepath.Dir(path)))
	if inSnapshot && filepath.Base(path) == snapshotMetaFile {
		return nil // plaintext: an index, a term and a checksum
	}
	r := bufio.NewReader(file)
	_, perr := r.Peek(1)
	empty := errors.Is(perr, io.EOF)
	if inSnapshot && filepath.Base(path) == database.SnapshotDataFile {
		if empty {
			return database.ErrEmptySnapshotData
		}
		return scanSnapshotFrames(r, needed)
	}
	if empty {
		return nil
	}
	epoch, err := encfs.HeaderEpoch(r)
	if err != nil {
		return errors.Join(errEpochScanUnknown, err)
	}
	needed(epoch)
	return nil
}

// fileStoreMarker is the one file pkg/storage/file writes in plaintext, in its
// store's directory, and fileStoreEncrypted what it holds in a store whose every
// other file is encrypted. A format the scan does not know is refused.
const (
	fileStoreMarker    = ".qrdb-file-format"
	fileStoreEncrypted = "4/encrypted"
)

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

// cleanDirs cleans and sorts dirs and drops duplicates.
func cleanDirs(dirs []string) []string {
	cleaned := make([]string, 0, len(dirs))
	for _, dir := range dirs {
		cleaned = append(cleaned, filepath.Clean(dir))
	}
	slices.Sort(cleaned)
	return slices.Compact(cleaned)
}

// outermostDirs cleans dirs and drops each one that is inside another.
func outermostDirs(dirs []string) []string {
	var out []string
	for _, dir := range cleanDirs(dirs) {
		if !slices.ContainsFunc(out, func(outer string) bool {
			_, under := pathUnder(dir, outer)
			return under
		}) {
			out = append(out, dir)
		}
	}
	return out
}
