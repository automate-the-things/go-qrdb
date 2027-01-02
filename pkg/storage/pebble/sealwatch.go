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

package pebble

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
)

// ErrBarrierSealed is the cause a *SealedError carries when the database's
// filesystem reported its barrier sealed before any file was refused.
var ErrBarrierSealed = errors.New("qrdb/storage/pebble: the at-rest barrier is sealed")

// SealedError is returned by SealWatch.Flush and SealWatch.Check when the
// at-rest barrier under the database's filesystem is sealed: no new file can
// be created until it is unsealed, so neither a flush nor the WAL rotation a
// full memtable needs can complete. Err is the barrier's own error, or
// ErrBarrierSealed, which Unwrap exposes to errors.Is.
type SealedError struct {
	Err error
}

func (e *SealedError) Error() string {
	if errors.Is(e.Err, ErrBarrierSealed) {
		return e.Err.Error()
	}
	return fmt.Sprintf("qrdb/storage/pebble: at-rest barrier sealed: %v", e.Err)
}

func (e *SealedError) Unwrap() error { return e.Err }

// SealWatch makes a sealed at-rest barrier a terminal condition for one Pebble
// database on an encrypting filesystem. Pebble retries a failed flush or
// compaction at once and forever, reporting every attempt to BackgroundError,
// and DB.Flush waits for a flush that cannot succeed while the barrier is
// sealed. The watch logs the first sealed error of an episode and counts the
// rest, ends the episode at the next flush or compaction that succeeds, and
// gives the database's writers Flush, which returns a *SealedError instead of
// waiting. The writer then stops: closing the database ends Pebble's retries.
//
// A sealed barrier also refuses the WAL file every flush and every memtable
// rotation creates, and Pebble panics when it cannot create one, which ends
// the process. When the filesystem can report its barrier's state (see
// pkg/seal/encfs), Check and Flush ask it first and refuse instead.
type SealWatch struct {
	logger   pebble.Logger
	isSealed func(error) bool
	// barrierSealed reports the filesystem's barrier state; nil when the
	// filesystem cannot report it.
	barrierSealed func() bool
	// gate is the filesystem barrier's quiesce gate, and lease this store's
	// hold on it (registered by Open); nil when the filesystem has none.
	gate  *quiesce.Gate
	lease *quiesce.Lease
	// dir is the directory Open registered lease under.
	dir string

	// cause mirrors the current episode's sealed error, nil while no
	// episode runs, so a read checks it with one atomic load.
	cause      atomic.Pointer[SealedError]
	mu         sync.Mutex
	episode    *sealEpisode // the current episode, or the next one to begin
	suppressed uint64       // sealed errors not logged in the episode
}

// sealEpisode is one sealed episode. cause is written once, before c closes,
// and never again, so a waiter that receives from c reads it without the lock:
// resume replaces the watch's episode and leaves this one as it was.
type sealEpisode struct {
	c     chan struct{} // closed when the episode begins
	cause error         // the episode's first sealed error; nil before it begins
}

func newSealEpisode() *sealEpisode { return &sealEpisode{c: make(chan struct{})} }

// NewSealWatch returns a watch that classifies a background error as sealed
// with isSealed and logs to logger. A nil isSealed leaves the classification
// to the filesystem's barrier state alone (see Attach).
// barrierSealedProbe returns the BarrierSealed method of fs, or of the
// filesys.FS that VFS presents as fs (an encfs.FS reaches Pebble that way,
// through WrapVFS), or nil when neither reports its barrier's state.
func barrierSealedProbe(fs vfs.FS) func() bool {
	if p, ok := fs.(interface{ BarrierSealed() bool }); ok {
		return p.BarrierSealed
	}
	if a, ok := fs.(*vfsFS); ok {
		if p, ok := a.fs.(interface{ BarrierSealed() bool }); ok {
			return p.BarrierSealed
		}
	}
	return nil
}

// quiesceGateProbe returns the seal-quiesce gate fs exposes, looking through
// the filesys adapter the same way barrierSealedProbe does; nil when fs has
// no gate.
func quiesceGateProbe(fs vfs.FS) *quiesce.Gate {
	if p, ok := fs.(interface{ Quiesce() *quiesce.Gate }); ok {
		return p.Quiesce()
	}
	if a, ok := fs.(*vfsFS); ok {
		if p, ok := a.fs.(interface{ Quiesce() *quiesce.Gate }); ok {
			return p.Quiesce()
		}
	}
	return nil
}

func NewSealWatch(logger pebble.Logger, isSealed func(error) bool) *SealWatch {
	return &SealWatch{logger: logger, isSealed: isSealed, episode: newSealEpisode()}
}

// Attach installs the watch on opts. Every listener already in opts still
// runs, except that a sealed background error reaches the watch alone, which
// is what bounds its logging. When opts.FS reports its barrier's state, the
// watch asks it before every flush (Flush, Check) and classifies a background
// error raised while the barrier is sealed as sealed.
func (w *SealWatch) Attach(opts *pebble.Options) {
	w.barrierSealed = barrierSealedProbe(opts.FS)
	w.gate = quiesceGateProbe(opts.FS)
	if w.gate != nil && w.barrierSealed == nil {
		// A filesystem over a barrier that cannot report its state fails
		// closed: an unreadable state is sealed, not unsealed.
		w.barrierSealed = func() bool { return true }
	}
	var prev pebble.EventListener
	if opts.EventListener != nil {
		prev = *opts.EventListener
	}
	prev.EnsureDefaults(w.logger)
	l := prev
	l.BackgroundError = func(err error) {
		if !w.observe(err) {
			prev.BackgroundError(err)
		}
	}
	l.FlushEnd = func(info pebble.FlushInfo) {
		if info.Err == nil {
			w.resume()
		}
		prev.FlushEnd(info)
	}
	l.CompactionEnd = func(info pebble.CompactionInfo) {
		if info.Err == nil {
			w.resume()
		}
		prev.CompactionEnd(info)
	}
	opts.EventListener = &l
}

// Err returns a *SealedError while the barrier is sealed, and nil otherwise.
func (w *SealWatch) Err() error {
	if e := w.cause.Load(); e != nil {
		return e
	}
	return nil
}

// Check returns a *SealedError while a sealed episode lasts or while the
// filesystem reports its barrier sealed, and nil otherwise. A writer calls it
// before any write that may rotate the WAL: Pebble panics when a sealed
// barrier refuses the new WAL file, so the refusal has to come first.
func (w *SealWatch) Check() error {
	if w == nil {
		return nil
	}
	if err := w.Err(); err != nil {
		return err
	}
	if w.barrierSealed != nil && w.barrierSealed() {
		return &SealedError{Err: ErrBarrierSealed}
	}
	return nil
}

// Readable returns a *SealedError when a read must be refused: while a
// sealed episode lasts, from the moment the barrier's quiesce gate closes
// (the moment Admit refuses writes), and while the filesystem reports its
// barrier sealed. It refuses from the close whether or not admitted work is
// still draining: that work reads through its own Admission, never through
// this check. It takes no lock. A nil *SealWatch admits every read.
func (w *SealWatch) Readable() error {
	if w == nil {
		return nil
	}
	if w.gate != nil && w.gate.Closed() {
		if e := w.cause.Load(); e != nil {
			return e
		}
		return &SealedError{Err: ErrBarrierSealed}
	}
	return w.sealedOrEpisode()
}

// sealedOrEpisode returns the current episode's *SealedError, or one for a
// barrier the filesystem reports sealed, and nil otherwise.
func (w *SealWatch) sealedOrEpisode() error {
	if e := w.cause.Load(); e != nil {
		return e
	}
	if w.barrierSealed != nil && w.barrierSealed() {
		return &SealedError{Err: ErrBarrierSealed}
	}
	return nil
}

// Admission is one operation Admit admitted: it holds the store's quiesce
// lease until Done, so a seal's drain waits for it. Work that must read
// before it ends (a recovery's reload of what it restored) reads through
// it, with PebbleStorage.Admitted: those reads are served after the gate
// closes, while every other reader is refused. An admission only admits
// reads of the store whose watch issued it: Admitted on another store
// returns that store unchanged. A nil *Admission is the one
// a store without a seal watch admits; its methods do nothing and refuse
// nothing.
type Admission struct {
	st *admissionState
}

// admissionState is the state every copy of an Admission shares: the watch
// that admitted the operation and the one release flag, so Done on any copy
// releases the lease once and every copy sees the release.
type admissionState struct {
	w    *SealWatch
	done atomic.Bool
	// ep is the watch's episode when Admit admitted the operation, which
	// had not begun then: once it begins the barrier has sealed under the
	// operation, and writes through the admission are refused for good,
	// even after a resume ends the episode. Nil only for an admission not
	// made by Admit, whose writes are refused.
	ep *sealEpisode
	// commit is set once a view of the admission has opened the admitted
	// operation's batch: the one batch whose commit the admission covers
	// (see claimCommit).
	commit atomic.Bool
}

// newAdmission returns an admission of w sharing one release flag.
func newAdmission(w *SealWatch) *Admission {
	return &Admission{st: &admissionState{w: w}}
}

// watch is the SealWatch that admitted a, nil for a nil or zero admission.
func (a *Admission) watch() *SealWatch {
	if a == nil || a.st == nil {
		return nil
	}
	return a.st.w
}

// Admit checks the barrier as Check does and, when it admits, returns an
// Admission that holds the store's quiesce lease until its Done, so a Seal
// waits for the operation before the key leaves memory. Once the barrier is
// sealing it refuses with the same *SealedError a sealed barrier gives.
// Every nil error is paired with one Done. A nil *SealWatch admits with a
// nil *Admission.
func (w *SealWatch) Admit() (*Admission, error) {
	if w == nil {
		return nil, nil
	}
	// A watch attached to a gate but holding no lease on it cannot keep
	// the gate's drain waiting: admitting through it would let work run
	// past the seal, so it refuses.
	if w.gate != nil && w.lease == nil {
		return nil, &SealedError{Err: ErrBarrierSealed}
	}
	if err := w.lease.Acquire(); err != nil {
		return nil, &SealedError{Err: ErrBarrierSealed}
	}
	// A sealed episode refuses here without the lock, which observe holds
	// while it logs the episode's first error.
	if err := w.Check(); err != nil {
		w.lease.Release()
		return nil, err
	}
	// Bind the admission to the current episode, then check again: an
	// episode that begins after the capture refuses the admission's writes,
	// and one that began and ended before it is no concern of this
	// operation.
	w.mu.Lock()
	ep := w.episode
	w.mu.Unlock()
	if err := w.Check(); err != nil {
		w.lease.Release()
		return nil, err
	}
	a := newAdmission(w)
	a.st.ep = ep
	return a, nil
}

// Done ends the admitted operation and releases its lease. A second Done
// does nothing.
func (a *Admission) Done() {
	if a == nil || a.st == nil || !a.st.done.CompareAndSwap(false, true) {
		return
	}
	a.st.w.lease.Release()
}

// Readable is the seal check a read made for the admitted operation
// passes: it refuses while a sealed episode lasts or the filesystem reports
// its barrier sealed, but not because the gate closed, since the seal's
// drain waits for this operation. After Done it is the store's public
// check, SealWatch.Readable.
func (a *Admission) Readable() error {
	if a == nil || a.st == nil {
		return nil
	}
	if a.st.done.Load() {
		return a.st.w.Readable()
	}
	return a.st.w.sealedOrEpisode()
}

// live reports whether a is an admission whose Done has not run.
func (a *Admission) live() bool {
	return a != nil && a.st != nil && !a.st.done.Load()
}

// writable is the seal check a write made for the admitted operation
// passes: Readable's, and the episode the operation was admitted in must not
// have begun. A sealed episode that began after Admit, even one a resume has
// since ended, refuses every later write of the operation with its cause:
// the barrier sealed under the operation, so the drain no longer covers its
// writes. A nil *Admission refuses nothing.
func (a *Admission) writable() error {
	if a == nil || a.st == nil {
		return nil
	}
	if err := a.Readable(); err != nil {
		return err
	}
	ep := a.st.ep
	if ep == nil {
		return &SealedError{Err: ErrBarrierSealed}
	}
	select {
	case <-ep.c:
		return ep.err()
	default:
		return nil
	}
}

// Writable is the seal check a write made for the admitted operation runs
// immediately before it changes the database (see writable): it refuses
// once a sealed episode has begun since Admit, even one a resume has
// since ended. A nil *Admission refuses nothing.
func (a *Admission) Writable() error {
	return a.writable()
}

// LiveOf reports whether a is an admission w issued whose Done has not
// run: the test an index gate makes before it lets a call run under a
// caller's admission instead of taking one of its own.
func (a *Admission) LiveOf(w *SealWatch) bool {
	return a.live() && a.watch() == w
}

// claimCommit reports whether the batch being opened through a view of a is
// the admitted operation's own commit: the first batch any view of the live
// admission opens, which is the update the admission was taken for (an
// Update's apply batch, opened before anything else writes under it). Every
// later batch, and every write outside a batch, is not that commit, and is
// admitted as a public write is. A nil or ended admission claims nothing.
func (a *Admission) claimCommit() bool {
	return a.live() && a.st.commit.CompareAndSwap(false, true)
}

// Close removes the store's lease from the barrier's quiesce gate; call it
// when the watched database closes. It is idempotent.
func (w *SealWatch) Close() {
	if w == nil {
		return
	}
	unregisterLease(w.dir, w.lease)
}

// leaseUnregisterHook is a test seam, nil in production: it runs with the
// store's directory each time Open or SealWatch.Close unregisters the
// store's quiesce lease.
var leaseUnregisterHook func(dir string)

// unregisterLease unregisters lease, the quiesce lease of the store at dir,
// and reports it to leaseUnregisterHook.
func unregisterLease(dir string, lease *quiesce.Lease) {
	lease.Unregister()
	if leaseUnregisterHook != nil {
		leaseUnregisterHook(dir)
	}
}

// Flush flushes db's memtable and waits for it, like DB.Flush, but returns a
// *SealedError rather than waiting while the barrier is sealed. Every flush
// rotates the WAL, so Flush refuses before calling into Pebble when Admit
// does, and holds the store's quiesce lease until the flush ends. It returns
// nil only when its flush completed: a flush whose wait an
// episode ended reports that episode's error even if the episode is over by
// the time it returns.
func (w *SealWatch) Flush(db *pebble.DB) error {
	adm, err := w.Admit()
	if err != nil {
		return err
	}
	defer adm.Done()
	w.mu.Lock()
	ep := w.episode
	w.mu.Unlock()
	done, err := db.AsyncFlush()
	if err != nil {
		return err
	}
	return ep.await(done)
}

// await waits for done or for the episode to begin. A flush that completed
// succeeds even if the episode began too; otherwise the episode's cause is
// the result, read from the episode itself and not from the watch, which a
// resume may have moved on since.
func (ep *sealEpisode) await(done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ep.c:
		select {
		case <-done:
			return nil
		default:
			return ep.err()
		}
	}
}

// sealed reports whether err comes of a sealed barrier: the classifier says
// so, or the filesystem reports its barrier sealed while the error is raised.
func (w *SealWatch) sealed(err error) bool {
	if w.isSealed != nil && w.isSealed(err) {
		return true
	}
	return w.barrierSealed != nil && w.barrierSealed()
}

// observe records err and reports whether it was a sealed error, logging only
// the first of an episode, before the episode begins.
func (w *SealWatch) observe(err error) bool {
	if !w.sealed(err) {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.episode.cause != nil {
		w.suppressed++
		return true
	}
	// Publish the cause and begin the episode together, before logging: a
	// read refuses and a Flush waiting on the episode returns its cause at
	// once, even while a slow logger blocks. A waiter woken by the close
	// reads the cause written just before it, so none runs ahead of the
	// cause, and none waits behind the log line.
	w.episode.cause = err
	w.cause.Store(&SealedError{Err: err})
	close(w.episode.c)
	w.logger.Errorf("background error: %s; flushes and compactions stop until the barrier is unsealed", err)
	return true
}

// resume ends an episode once a flush or compaction succeeds again.
func (w *SealWatch) resume() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.episode.cause == nil {
		return
	}
	w.logger.Infof("barrier unsealed: flushes and compactions resumed after %d further sealed errors", w.suppressed)
	w.episode, w.suppressed = newSealEpisode(), 0
	w.cause.Store(nil)
}

// err returns the episode's *SealedError once it has begun, and nil before.
// The caller holds the watch's lock or has received from ep.c.
func (ep *sealEpisode) err() error {
	if ep.cause == nil {
		return nil
	}
	return &SealedError{Err: ep.cause}
}

// Open opens the Pebble database in dir with a SealWatch attached, so a
// sealed at-rest barrier under opts.FS is a typed, terminal error with bounded
// logging rather than a flush that never returns. isSealed classifies a
// background error as the barrier's; it may be nil (see NewSealWatch). opts is
// cloned, not modified; a nil opts opens with Pebble's defaults except the
// format, and a nil Logger is the package's slog logger.
//
// Every store opens at the pinned FormatMajorVersion, never at Pebble's
// default: a new store is created at it and an older store is raised to it.
// An opts.FormatMajorVersion above the pin is a *ConfigError, and a store
// whose on-disk format is above the pin (a newer build wrote it) is refused
// with a *FormatVersionError.
func Open(dir string, opts *pebble.Options, isSealed func(error) bool) (*pebble.DB, *SealWatch, error) {
	o := &pebble.Options{}
	if opts != nil {
		o = opts.Clone()
	}
	if o.FormatMajorVersion > formatPin {
		return nil, nil, &ConfigError{
			Field:   "FormatMajorVersion",
			Message: o.FormatMajorVersion.String() + " is above the pinned format " + formatPin.String(),
		}
	}
	o.FormatMajorVersion = formatPin
	if o.Logger == nil {
		o.Logger = NewLogger(nil)
	}
	seals := NewSealWatch(o.Logger, isSealed)
	seals.Attach(o)
	// pebble.Open recovers and creates files under the barrier's key, so it
	// holds the lease: a seal drains it, and a closed gate refuses it.
	lease := seals.gate.Register(dir)
	if err := lease.Acquire(); err != nil {
		unregisterLease(dir, lease)
		return nil, nil, &SealedError{Err: ErrBarrierSealed}
	}
	if o.FS == nil {
		// Pebble's own default: the directory syncs below go through the FS
		// the store opens on.
		o.FS = vfs.Default
	}
	var created []string
	if !o.ReadOnly {
		created = missingDirs(o.FS, dir)
		if o.WALDir != "" && o.WALDir != dir {
			created = append(created, missingDirs(o.FS, o.WALDir)...)
		}
	}
	db, err := pebble.Open(dir, o)
	lease.Release()
	if err != nil {
		unregisterLease(dir, lease)
		return nil, nil, err
	}
	if onDisk := db.FormatMajorVersion(); onDisk > formatPin {
		_ = db.Close()
		unregisterLease(dir, lease)
		return nil, nil, &FormatVersionError{Dir: dir, OnDisk: onDisk, Pinned: formatPin}
	}
	// pebble.Open creates dir (MkdirAll) and syncs it, but never syncs the
	// parent of a directory it created: after a power loss the new store's
	// directory, and every acknowledged write in it, is gone.
	if err := syncParents(o.FS, created); err != nil {
		_ = db.Close()
		unregisterLease(dir, lease)
		return nil, nil, err
	}
	seals.lease = lease
	seals.dir = dir
	return db, seals, nil
}

// missingDirs returns dir and each of its ancestors that does not exist on fs
// yet, deepest first: the directories an open of a store in dir creates.
// It stops at the first ancestor that exists, or that Stat cannot answer
// for (the open then reports that error itself).
func missingDirs(fs vfs.FS, dir string) []string {
	var missing []string
	for d := dir; ; {
		if _, err := fs.Stat(d); !errors.Is(err, os.ErrNotExist) {
			return missing
		}
		missing = append(missing, d)
		parent := fs.PathDir(d)
		if parent == d {
			return missing
		}
		d = parent
	}
}

// syncParents makes each directory in dirs durable in its parent: it syncs
// every parent, through fs, so a recording FS sees each sync.
func syncParents(fs vfs.FS, dirs []string) error {
	for _, d := range dirs {
		parent := fs.PathDir(d)
		f, err := fs.OpenDir(parent)
		if err != nil {
			return err
		}
		err = f.Sync()
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
	return nil
}
