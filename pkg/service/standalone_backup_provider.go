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

package service

import (
	"bytes"
	"cmp"
	"context"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// BackupRunMode is the run mode a backup was taken in. A backup of one mode
// is never restored on a node of the other: there is no conversion between
// the two.
type BackupRunMode string

const (
	// BackupRunModeRaft is a backup of a raft node's shards.
	BackupRunModeRaft BackupRunMode = "raft"
	// BackupRunModeStandalone is a backup of a standalone node's units.
	BackupRunModeStandalone BackupRunMode = "standalone"
)

// BackupUnitKind names what a standalone backup unit holds.
type BackupUnitKind string

const (
	// BackupUnitSystem is the node's local storage: every system database
	// as a namespace over the one engine set.
	BackupUnitSystem BackupUnitKind = "system"
	// BackupUnitTenant is one isolated tenant's store: its home, its
	// verifiable logs and its databases.
	BackupUnitTenant BackupUnitKind = "tenant"

	// backupUnitAudit is the kind of the audit trail prefix. It is not an
	// addressable unit: no provider lists it, and only a full restore
	// imports it.
	backupUnitAudit BackupUnitKind = "audit"
)

// BackupUnit addresses one unit of a standalone backup by name: the system
// store, or one tenant's store. Databases lists the database names the unit
// holds (or, in a selective request, the ones selected).
type BackupUnit struct {
	Kind      BackupUnitKind
	TenantID  string
	Databases []string
	// SharedStore marks a tenant unit whose databases live in the node's
	// shared system store under the tenant's namespace prefixes (a
	// barrier-isolated tenant) rather than on a tenant host of its own (a
	// volume-isolated tenant), so a restore that creates the tenant imports
	// the unit's database part where it was captured from.
	SharedStore bool
	// Record is the tenant's catalog record as the unit's authenticated
	// data carries it. A restore sets it before the target's units are
	// listed, so a tenant the restore provisions takes the posture its
	// record names (who may unseal its barrier), not a default.
	Record []byte
	// Keyring is the tenant barrier's sealed root-key blob: set only for a
	// self-managed tenant, still sealed under the tenant's own key. A
	// restore onto a node holding no barrier for the tenant registers the
	// barrier and imports it, sealed.
	Keyring []byte
}

// Name is the unit's stable name: "system" or "tenant/<id>".
func (u BackupUnit) Name() string {
	if u.Kind == BackupUnitTenant {
		return string(BackupUnitTenant) + "/" + u.TenantID
	}
	return string(u.Kind)
}

// BackupFence pauses every write on the node for as long as the returned
// release is not called. A capture holds it only while it opens one snapshot
// per unit and the files of the audit trail.
type BackupFence interface {
	Acquire(ctx context.Context) (release func(), err error)
}

// BackupFenceFunc adapts a function to BackupFence.
type BackupFenceFunc func(ctx context.Context) (func(), error)

// Acquire calls f.
func (f BackupFenceFunc) Acquire(ctx context.Context) (func(), error) { return f(ctx) }

// StandaloneUnitSource is one unit's store as the node reads it: through the
// unit's barrier, so the records are plaintext. Physical barrier ciphertext
// is never captured, since a fresh node could not decrypt it.
type StandaloneUnitSource struct {
	Unit BackupUnit
	// Store is the unit's key-value part: the system store for the system
	// unit, an isolated tenant's home store (its barrier backend) for a
	// tenant unit.
	Store storage.Storage
	// DatabasePrefix returns every key prefix a database's keys sit under
	// inside Store. It is required only for a request that names Databases,
	// and gives at least one prefix, none of them empty, for each of them.
	DatabasePrefix func(database string) [][]byte
	// Exclude lists the key prefixes inside Store that another unit
	// carries: the databases of barrier-isolated tenants share the system
	// store under their namespace prefixes, and their tenant's unit holds
	// them. The unit captures no record under one. No prefix is empty.
	Exclude [][]byte
}

// StandaloneUnitCapture is one unit's logical dump.
type StandaloneUnitCapture struct {
	Unit BackupUnit
	// Listed is the unit's databases at the capture's cut.
	Listed []string
	Data   []byte
}

// StandaloneCapture is one consistent point across every captured unit.
type StandaloneCapture struct {
	Units []StandaloneUnitCapture
	// Audit is the audit trail at the fence point: every rotated file the
	// node still keeps, whole, then the active file up to AuditOffset, each
	// framed with its name (decodeTrail splits them). It is empty when the
	// node has no trail or nothing was written to it.
	Audit []byte
	// AuditOffset is the size of the active trail file at the fence point.
	AuditOffset int64
}

// StandaloneUnitProvider is the standalone counterpart of
// ShardSnapshotProvider: it addresses a node's units by name.
type StandaloneUnitProvider interface {
	// Units lists every unit the node holds, system first, tenants sorted.
	Units(ctx context.Context) ([]BackupUnit, error)
	// Capture takes one consistent point across the named units, or across
	// every unit the node holds when units is nil. The capture holds the
	// units' records as plaintext and checks no permission: the caller must
	// authorise access to every unit it names, and to all of the node's
	// units when it names none.
	Capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error)
	// RestoreUnit imports data, one unit as Capture encoded it, into the
	// node's unit of the same name, all of it or nothing. A target that
	// holds a record is refused with *RestoreTargetNotEmptyError. It checks
	// no permission: the caller must authorise access to the unit, and must
	// have authenticated data.
	RestoreUnit(ctx context.Context, unit BackupUnit, data []byte) error
	// RestoreAudit writes data, the audit trail as Capture read it, as the
	// node's trail. A trail that holds a byte is refused with
	// *RestoreTargetNotEmptyError, also when data is empty. It checks no
	// permission: the caller must authorise a restore of the node's trail,
	// and must have authenticated data.
	RestoreAudit(ctx context.Context, data []byte) error
	// CheckRestoreTargets refuses units, and with audit set the audit trail,
	// whose restore the node would refuse for what it holds now, so a restore
	// of several units learns it before the first import. Units and the trail
	// together are a full restore: then every unit the node holds must be
	// empty, also one that units does not name. RestoreUnit and
	// RestoreAudit check their target again. It checks no permission: the
	// caller must authorise access to every unit, since the answer tells
	// whether a unit holds data.
	CheckRestoreTargets(ctx context.Context, units []BackupUnit, audit bool) error
}

// LocalUnitProvider is the StandaloneUnitProvider of a standalone node.
type LocalUnitProvider struct {
	fence BackupFence
	// sources lists the node's units; with create set it also creates
	// (under the target's own barrier) a tenant unit that does not exist. It
	// is never called with create set while fence is held. A tenant it
	// created is empty, and leaves no record in the system unit's scope: a
	// restore creates its tenants before it checks that the system unit is
	// empty.
	sources   func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error)
	auditPath string
	// serial keeps a capture and a restore of the node's units apart, so a
	// capture never sees a unit half restored: a restore's own writes do
	// not pass the write fence.
	serial *sync.Mutex
}

var _ StandaloneUnitProvider = (*LocalUnitProvider)(nil)

// NewLocalUnitProvider builds the provider over a node-wide write fence, the
// node's unit sources and the audit trail file path (empty when the node has
// no trail).
func NewLocalUnitProvider(fence BackupFence, sources func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error), auditPath string) *LocalUnitProvider {
	return &LocalUnitProvider{fence: fence, sources: sources, auditPath: auditPath, serial: &sync.Mutex{}}
}

// WithSerial makes the provider share serial with every other provider
// built over the same node's units, so capture and restore through any of
// them never interleave. It is called before the provider is used, and
// returns p.
func (p *LocalUnitProvider) WithSerial(serial *sync.Mutex) *LocalUnitProvider {
	p.serial = serial
	return p
}

// Units lists the node's units.
func (p *LocalUnitProvider) Units(ctx context.Context) ([]BackupUnit, error) {
	srcs, err := p.sources(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list the node's backup units: %w", err)
	}
	units := make([]BackupUnit, 0, len(srcs))
	for _, src := range srcs {
		units = append(units, src.Unit)
	}
	sortUnits(units)
	return units, nil
}

// captureMembershipAttempts bounds how often a whole-node capture is taken
// again because the node's units changed before its fence.
const captureMembershipAttempts = 3

// errUnitsChanged reports a whole-node capture whose units changed between
// their listing and the fence.
var errUnitsChanged = errors.New("the node's units kept changing during the capture")

// Capture opens one snapshot per unit and every file of the audit trail
// inside one fence, releases the fence and reads them outside it.
// It checks no permission: the caller must authorise access to every unit
// it names, and to all of the node's units when units is nil.
func (p *LocalUnitProvider) Capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error) {
	// A whole-node capture's membership is the node's units at the cut: a
	// tenant or database created (or removed) between the listing and the
	// fence changes it, and the capture is taken again.
	for range captureMembershipAttempts {
		out, err := p.capture(ctx, units)
		if !errors.Is(err, errUnitsChanged) {
			return out, err
		}
	}
	return nil, &BackupCreateError{Err: errUnitsChanged}
}

// membership is the names and listed databases of srcs, whatever order the
// node lists either in.
func membership(srcs []StandaloneUnitSource) []string {
	out := make([]string, 0, len(srcs))
	for _, src := range srcs {
		dbs := slices.Sorted(slices.Values(src.Unit.Databases))
		out = append(out, src.Unit.Name()+"\x00"+strings.Join(dbs, "\x00"))
	}
	slices.Sort(out)
	return out
}

// capture is one attempt of Capture. It returns errUnitsChanged, and
// captures nothing, when units is nil and the node's units changed before
// the fence. The caller must authorise access to the units.
func (p *LocalUnitProvider) capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error) {
	cut, err := p.cut(ctx, units)
	if err != nil {
		return nil, err
	}
	out, err := cut.read(ctx)
	if err := errors.Join(err, cut.close()); err != nil {
		return nil, err
	}
	return out, nil
}

// captureCut is the consistent point of a capture: what was opened under
// the fence and is read once the fence is released.
type captureCut struct {
	units []cutUnit
	// trail is the audit trail's files, the rotated ones first and the
	// active one last, nil when the node has none. offset is the active
	// file's size at the cut.
	trail  []trailFile
	offset int64
}

// cutUnit is one unit at the cut. src.Unit.Databases is the selection, and
// listed every database the unit holds.
type cutUnit struct {
	src    StandaloneUnitSource
	listed []string
	snap   storage.Snapshot
}

// cut opens a snapshot of every captured unit and the audit trail while it
// holds the fence, and releases the fence on every return.
func (p *LocalUnitProvider) cut(ctx context.Context, units []BackupUnit) (_ *captureCut, err error) {
	// serial is taken before the units are listed: a restore holds it until
	// its unit is complete, so a capture never lists a unit half restored.
	p.serial.Lock()
	defer p.serial.Unlock()
	before, err := p.sources(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list the node's backup units: %w", err)
	}
	// A request the node cannot serve is refused before it pauses writes.
	if _, err := cutUnits(before, units); err != nil {
		return nil, err
	}

	release, err := p.fence.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire the backup's write fence: %w", err)
	}
	defer release()
	// The fence holds every write that creates or removes a tenant or a
	// database, so the sources listed now are the ones at the cut. Those of
	// the first listing may be stale: a store replaced since, or a tenant
	// created since whose records the system unit would not yet exclude.
	atCut, err := p.sources(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list the node's backup units at the cut: %w", err)
	}
	if units == nil && !slices.Equal(membership(atCut), membership(before)) {
		return nil, errUnitsChanged
	}
	c := &captureCut{}
	defer func() {
		if err != nil {
			err = errors.Join(err, c.close())
		}
	}()
	if c.units, err = cutUnits(atCut, units); err != nil {
		return nil, err
	}
	for i := range c.units {
		u := &c.units[i]
		snap, err := u.src.Store.Snapshot()
		if err != nil {
			return nil, fmt.Errorf("unit %s: open its snapshot: %w", u.src.Unit.Name(), err)
		}
		u.snap = snap
	}
	if c.trail, err = openTrail(ctx, p.auditPath); err != nil {
		return nil, err
	}
	if n := len(c.trail); n > 0 {
		c.offset = c.trail[n-1].size
	}
	return c, nil
}

// cutUnits picks the requested units out of srcs, in the request's order:
// every unit whole, in sortUnits order, when units is nil. It refuses a
// request it cannot meet in full, since the backup would lack that data
// without a word.
func cutUnits(srcs []StandaloneUnitSource, units []BackupUnit) ([]cutUnit, error) {
	byName := make(map[string]StandaloneUnitSource, len(srcs))
	for _, src := range srcs {
		name := src.Unit.Name()
		if _, dup := byName[name]; dup {
			return nil, &BackupCreateError{Err: fmt.Errorf("the node lists unit %s twice", name)}
		}
		if src.Store == nil {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s has no store", name)}
		}
		byName[name] = src
	}
	if units == nil {
		for _, src := range srcs {
			whole := src.Unit
			whole.Databases = nil
			units = append(units, whole)
		}
		sortUnits(units)
	}
	if len(units) == 0 {
		return nil, &BackupCreateError{Err: errors.New("no unit to capture")}
	}
	out := make([]cutUnit, 0, len(units))
	taken := make(map[string]bool, len(units))
	for _, u := range units {
		name := u.Name()
		src, ok := byName[name]
		if !ok {
			return nil, &BackupCreateError{Err: fmt.Errorf("the node holds no unit %s", name)}
		}
		if taken[name] {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s is requested twice", name)}
		}
		taken[name] = true
		listed := src.Unit.Databases
		for _, db := range u.Databases {
			if !slices.Contains(listed, db) {
				return nil, &BackupCreateError{Err: fmt.Errorf("unit %s holds no database %q", name, db)}
			}
		}
		src.Unit.Databases = u.Databases
		out = append(out, cutUnit{src: src, listed: listed})
	}
	return out, nil
}

// trailFile is one file of the audit trail, opened at the cut.
type trailFile struct {
	path string
	// suffix is what a rotated file's name adds between the stem and the
	// extension of the active file's name, and empty for the active file. A
	// restore names the file by it, whatever the target calls its trail.
	suffix string
	f      *os.File
	size   int64
}

const (
	// trailAttempts bounds how often the trail is opened again because it
	// rotated meanwhile, and trailBackoff is the pause before the second
	// attempt, doubled after each. Writes are paused while it lasts.
	trailAttempts = 5
	trailBackoff  = time.Millisecond
)

var (
	// errTrailRotating reports a trail whose files changed while they were
	// opened.
	errTrailRotating = errors.New("its files kept changing during the capture")
	// errTrailNoActive reports a trail with rotated files and no active one:
	// a rotation between its rename and its reopen, or a deleted log.
	errTrailNoActive = errors.New("its active file is missing while rotated files remain")
)

// openTrail opens every file of the audit trail whose active file is at path
// and records their sizes: the rotated files in name order, then the active
// one. It returns none when path is empty or nothing was written there yet.
// The capture reads the files opened here, so a trail rotated, replaced or
// pruned after the cut does not change the backup. The trail's writer may
// rotate it meanwhile, since a refused request is audited without passing
// the fence; the files are then opened again.
func openTrail(ctx context.Context, path string) (_ []trailFile, err error) {
	if path == "" {
		return nil, nil
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open the audit trail %s: %w", path, err)
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	backoff := trailBackoff
	for attempt := 1; ; attempt++ {
		files, err := openTrailOnce(root, path)
		if err == nil {
			return files, nil
		}
		if attempt == trailAttempts || !errors.Is(err, errTrailRotating) && !errors.Is(err, errTrailNoActive) {
			return nil, fmt.Errorf("open the audit trail %s: %w", path, err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("open the audit trail %s: %w", path, ctx.Err())
		case <-time.After(backoff):
		}
		backoff *= 2
	}
}

// openTrailOnce is one attempt of openTrail. A rotation adds a name to the
// trail's directory, so the files opened are one state of the trail only
// when the directory lists the same names before and after.
func openTrailOnce(root *os.Root, path string) ([]trailFile, error) {
	names, err := trailNames(root, path)
	if err != nil {
		return nil, err
	}
	files, openErr := openTrailFiles(root, path, names)
	after, err := trailNames(root, path)
	switch {
	case err != nil:
	case !slices.Equal(names, after):
		err = errTrailRotating
	case openErr != nil:
		err = openErr
	case len(names) > 0 && names[len(names)-1] != filepath.Base(path):
		err = errTrailNoActive
	default:
		return files, nil
	}
	return nil, errors.Join(err, closeTrail(files))
}

// trailNames lists the names of the trail's files in root: the rotated ones
// sorted, then the active one when it is there. A rotated file is named as
// pkg/audit's chain verification recognises it: the active file's stem, a
// dash and anything, then the active file's extension.
func trailNames(root *os.Root, path string) ([]string, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	entries, err := dir.ReadDir(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, err
	}
	base := filepath.Base(path)
	stem, ext := splitTrailName(base)
	var names []string
	active := false
	for _, e := range entries {
		name := e.Name()
		if name == base {
			active = true
		} else if !e.IsDir() && strings.HasPrefix(name, stem+"-") && filepath.Ext(name) == ext {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if active {
		names = append(names, base)
	}
	return names, nil
}

// splitTrailName splits the active trail file's name into its stem and its
// extension; a rotated file's name puts a suffix between the two.
func splitTrailName(base string) (stem, ext string) {
	ext = filepath.Ext(base)
	return strings.TrimSuffix(base, ext), ext
}

// openTrailFiles opens the named files of the trail in root. On an error it
// returns the files opened until then, for the caller to close.
func openTrailFiles(root *os.Root, path string, names []string) ([]trailFile, error) {
	stem, ext := splitTrailName(filepath.Base(path))
	files := make([]trailFile, 0, len(names))
	for _, name := range names {
		t := trailFile{
			path:   filepath.Join(filepath.Dir(path), name),
			suffix: strings.TrimSuffix(strings.TrimPrefix(name, stem), ext),
		}
		f, err := root.Open(name)
		if err != nil {
			return files, fmt.Errorf("file %s: %w", t.path, err)
		}
		t.f = f
		files = append(files, t)
		fi, err := f.Stat()
		if err == nil && !fi.Mode().IsRegular() {
			err = errors.New("it is not a regular file")
		}
		if err != nil {
			return files, fmt.Errorf("file %s: %w", t.path, err)
		}
		files[len(files)-1].size = fi.Size()
	}
	return files, nil
}

// closeTrail closes the trail files.
func closeTrail(files []trailFile) error {
	var errs []error
	for _, t := range files {
		if err := t.f.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close the audit trail file %s: %w", t.path, err))
		}
	}
	return errors.Join(errs...)
}

// encodeTrail reads every trail file up to its size at the cut and frames it
// behind its suffix, the active file last. A trail nothing was written to is
// empty.
func encodeTrail(ctx context.Context, files []trailFile) ([]byte, error) {
	var total int64
	for _, t := range files {
		total += t.size + int64(len(t.suffix)) + 2*binary.MaxVarintLen64
	}
	if len(files) == 0 || len(files) == 1 && files[0].size == 0 {
		return nil, nil
	}
	buf := make([]byte, 0, total)
	for _, t := range files {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("read the audit trail file %s: %w", t.path, err)
		}
		buf = binary.AppendUvarint(buf, uint64(len(t.suffix)))
		buf = append(buf, t.suffix...)
		buf = binary.AppendUvarint(buf, uint64(t.size))
		start := len(buf)
		buf = buf[:start+int(t.size)]
		if _, err := io.ReadFull(t.f, buf[start:]); err != nil {
			return nil, fmt.Errorf("read the audit trail file %s up to offset %d: %w", t.path, t.size, err)
		}
	}
	return buf, nil
}

// trailPart is one trail file as a backup holds it.
type trailPart struct {
	suffix string
	data   []byte
}

// decodeTrail splits what encodeTrail framed. It refuses a trail without its
// active file last, and a suffix that could name anything but a rotated file
// in the trail's own directory.
func decodeTrail(data []byte) ([]trailPart, error) {
	var parts []trailPart
	for r := bytes.NewReader(data); r.Len() > 0; {
		suffix, err := readUvarintBytes(r)
		if err != nil {
			return nil, fmt.Errorf("read the name of audit trail file %d: %w", len(parts), err)
		}
		content, err := readUvarintBytes(r)
		if err != nil {
			return nil, fmt.Errorf("read audit trail file %d: %w", len(parts), err)
		}
		if active := r.Len() == 0; active != (len(suffix) == 0) {
			return nil, fmt.Errorf("audit trail file %d of the backup: the active file is not the last one", len(parts))
		}
		if len(suffix) > 0 && (suffix[0] != '-' || bytes.ContainsAny(suffix, "/\\\x00")) {
			return nil, fmt.Errorf("audit trail file %d of the backup: %q does not name a rotated file", len(parts), suffix)
		}
		parts = append(parts, trailPart{suffix: string(suffix), data: content})
	}
	return parts, nil
}

// restoreTrail puts a captured trail back at path, the active file, with its
// rotated files beside it, so the trail verifies from its first retained
// record. It runs before the node opens its trail, and refuses a target that
// already holds one: only an empty active file is replaced. A failed restore
// removes what it wrote. The retention of a rotated file counts from the
// restore, which writes it anew.
func restoreTrail(path string, data []byte) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("restore the audit trail %s: %w", path, err)
		}
	}()
	parts, err := decodeTrail(data)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	base := filepath.Base(path)
	names, err := trailNames(root, path)
	if err != nil {
		return err
	}
	for _, name := range names {
		fi, err := root.Lstat(name)
		if err != nil {
			return err
		}
		if name != base || !fi.Mode().IsRegular() || fi.Size() > 0 {
			return fmt.Errorf("the target already holds the trail file %s", name)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	if len(names) > 0 {
		if err := root.Remove(base); err != nil {
			return err
		}
	}
	var written []string
	defer func() {
		if err == nil {
			return
		}
		for _, name := range written {
			err = errors.Join(err, root.Remove(name))
		}
	}()
	stem, ext := splitTrailName(base)
	for _, part := range parts {
		name := stem + part.suffix + ext
		f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		written = append(written, name)
		_, err = f.Write(part.data)
		if err == nil {
			err = f.Sync()
		}
		if err := errors.Join(err, f.Close()); err != nil {
			return fmt.Errorf("write the trail file %s: %w", name, err)
		}
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// read dumps every unit of the cut and the audit trail as it was there.
func (c *captureCut) read(ctx context.Context) (*StandaloneCapture, error) {
	out := &StandaloneCapture{AuditOffset: c.offset, Units: make([]StandaloneUnitCapture, 0, len(c.units))}
	for _, u := range c.units {
		storePart, err := dumpUnit(ctx, u.snap, u.src)
		if err != nil {
			return nil, err
		}
		out.Units = append(out.Units, StandaloneUnitCapture{Unit: u.src.Unit, Listed: u.listed, Data: encodeUnitParts(storePart, nil, nil, nil)})
	}
	var err error
	if out.Audit, err = encodeTrail(ctx, c.trail); err != nil {
		return nil, err
	}
	return out, nil
}

// close releases the snapshots and the trail files the cut opened.
func (c *captureCut) close() error {
	var errs []error
	for _, u := range c.units {
		if u.snap == nil {
			continue
		}
		if err := u.snap.Close(); err != nil {
			errs = append(errs, fmt.Errorf("unit %s: close its snapshot: %w", u.src.Unit.Name(), err))
		}
	}
	return errors.Join(append(errs, closeTrail(c.trail))...)
}

// RestoreUnit imports data into the target unit under the write fence, all
// of it or nothing, and refuses a target that holds any record. A tenant the
// node does not hold is created by its sources. It checks no permission: the
// caller must authorise access to the unit, and must have authenticated data.
func (p *LocalUnitProvider) RestoreUnit(ctx context.Context, unit BackupUnit, data []byte) error {
	// What can be refused by the request alone is refused before the sources
	// create a tenant for it.
	if err := checkRestoreUnit(unit); err != nil {
		return err
	}
	storePart, err := decodeStoreUnit(data)
	if err != nil {
		return restoreFault(unit, err)
	}
	p.serial.Lock()
	defer p.serial.Unlock()
	srcs, err := p.sources(ctx, []BackupUnit{unit})
	if err != nil {
		return restoreFault(unit, fmt.Errorf("list the node's backup units: %w", err))
	}
	if _, err := restoreSource(srcs, unit); err != nil {
		return err
	}
	return p.loadUnit(ctx, unit, storePart)
}

// RestoreAudit writes data as the node's audit trail, and refuses a trail
// that holds a byte, also when data is empty: a backup of a node without a
// trail must not be taken as the history of one that has records. It holds
// the write fence from that check to the last byte, as loadUnit does. A write
// that fails leaves the trail empty. It checks no permission: the caller must
// authorise a restore of the node's trail, and must have authenticated data.
func (p *LocalUnitProvider) RestoreAudit(ctx context.Context, data []byte) error {
	p.serial.Lock()
	defer p.serial.Unlock()
	if len(data) == 0 {
		return refuseNonemptyAudit(p.auditPath)
	}
	if p.auditPath == "" {
		return errNoTrail()
	}
	release, err := p.fence.Acquire(ctx)
	if err != nil {
		return auditFault(fmt.Errorf("acquire the restore's write fence: %w", err))
	}
	defer release()
	return p.importAudit(data)
}

// errNoTrail is the refusal of a trail's restore onto a node without one.
func errNoTrail() error { return auditFault(errors.New("the node has no audit trail")) }

// importAudit writes data to the node's empty audit trail. The caller holds
// p.serial and the write fence.
func (p *LocalUnitProvider) importAudit(data []byte) (err error) {
	f, err := openAuditTarget(p.auditPath)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, auditFault(fmt.Errorf("close it: %w", cerr)))
		}
	}()
	if err := writeTrail(f, data); err != nil {
		return auditFault(err)
	}
	return nil
}

// auditFault is the refusal or failure of the audit trail's restore.
func auditFault(err error) error {
	return restoreFault(BackupUnit{Kind: backupUnitAudit}, err)
}

// trailFile is what writeTrail needs of the audit trail file.
type trailFile interface {
	io.Writer
	Truncate(size int64) error
	Sync() error
}

// writeTrail writes data to the empty trail f and syncs it. When either
// fails it empties f again: a part of a trail would read as all of it, and
// would refuse the next restore.
func writeTrail(f trailFile, data []byte) error {
	_, err := f.Write(data)
	if err != nil {
		err = fmt.Errorf("write it: %w", err)
	} else if err = f.Sync(); err != nil {
		err = fmt.Errorf("sync it: %w", err)
	}
	if err == nil {
		return nil
	}
	if terr := f.Truncate(0); terr != nil {
		return errors.Join(err, fmt.Errorf("empty it again: %w", terr))
	}
	return err
}

// refuseNonemptyAudit refuses an audit trail at path that holds a byte, is
// not a regular file, or is a link that leaves the trail's own directory. A
// node without a trail, and a trail nothing was written to, pass.
func refuseNonemptyAudit(path string) (err error) {
	if path == "" {
		return nil
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return auditFault(fmt.Errorf("open its directory: %w", err))
	}
	defer func() {
		if cerr := root.Close(); cerr != nil {
			err = errors.Join(err, auditFault(fmt.Errorf("close its directory: %w", cerr)))
		}
	}()
	// The file is not opened to be looked at: a pipe would block.
	fi, err := root.Stat(filepath.Base(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return checkEmptyTrail(fi, err)
}

// checkEmptyTrail refuses an audit trail that is not a regular file or holds
// a byte. fi and err are what its Stat returned.
func checkEmptyTrail(fi os.FileInfo, err error) error {
	switch {
	case err != nil:
		return auditFault(fmt.Errorf("check that it is empty: %w", err))
	case !fi.Mode().IsRegular():
		return auditFault(fmt.Errorf("%s is not a regular file", fi.Name()))
	case fi.Size() > 0:
		return &RestoreTargetNotEmptyError{Unit: BackupUnit{Kind: backupUnitAudit}.Name()}
	}
	return nil
}

// openAuditTarget opens the empty audit trail at path to append to, and
// creates it when nothing was written there yet. It looks at the trail and
// opens it through one handle of its directory, so both are of the same
// directory, and a link that leaves it is refused.
func openAuditTarget(path string) (_ *os.File, err error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, auditFault(fmt.Errorf("open its directory: %w", err))
	}
	name := filepath.Base(path)
	var f *os.File
	// The file is not opened to be looked at: a pipe would block.
	fi, err := root.Stat(name)
	absent := errors.Is(err, os.ErrNotExist)
	if !absent {
		err = checkEmptyTrail(fi, err)
	}
	if absent || err == nil {
		f, err = openEmptyTrail(root, name, absent)
	}
	if cerr := root.Close(); cerr != nil {
		err = errors.Join(err, auditFault(fmt.Errorf("close its directory: %w", cerr)))
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}
	if err != nil {
		return nil, err
	}
	return f, nil
}

// openEmptyTrail opens the trail name inside root to append to. With create
// set it makes the file, and refuses one that is there by now. It checks the
// file it opened, which may not be the one that was looked at before.
func openEmptyTrail(root *os.Root, name string, create bool) (*os.File, error) {
	flags := os.O_WRONLY | os.O_APPEND
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := root.OpenFile(name, flags, 0o600)
	if err != nil {
		return nil, auditFault(fmt.Errorf("open it: %w", err))
	}
	if err := checkEmptyTrail(f.Stat()); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// CheckRestoreTargets refuses a unit that holds a record, or that the node
// could not restore, and with audit set an audit trail that holds a byte. It
// creates nothing: a tenant the node does not hold yet is empty. Units and the
// audit trail together are a full restore, and then a unit of the node that
// units does not name must be empty too. It takes no write fence, so its
// answer is what the node holds now; RestoreUnit and RestoreAudit check again
// under the fence. It checks no permission: the caller must authorise access
// to every unit it names.
func (p *LocalUnitProvider) CheckRestoreTargets(ctx context.Context, units []BackupUnit, audit bool) error {
	p.serial.Lock()
	defer p.serial.Unlock()
	_, err := p.checkTargets(ctx, units, audit, true)
	return err
}

// checkTargets is CheckRestoreTargets for a caller that holds p.serial. It
// returns the targets of units, in their order, as the node lists them now. A
// tenant the node does not hold has none yet when absent allows it, and is
// refused otherwise.
func (p *LocalUnitProvider) checkTargets(ctx context.Context, units []BackupUnit, audit, absent bool) ([]StandaloneUnitSource, error) {
	named := make(map[string]bool, len(units))
	for _, u := range units {
		if err := checkRestoreUnit(u); err != nil {
			return nil, err
		}
		if named[u.Name()] {
			return nil, restoreFault(u, errors.New("it is requested twice"))
		}
		named[u.Name()] = true
	}
	if audit {
		if err := refuseNonemptyAudit(p.auditPath); err != nil {
			return nil, err
		}
	}
	if len(units) == 0 {
		// The trail is restored before the node can list its units.
		return nil, nil
	}
	srcs, err := p.sources(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list the node's backup units: %w", err)
	}
	targets := make([]StandaloneUnitSource, 0, len(units))
	for _, u := range units {
		held := slices.ContainsFunc(srcs, func(src StandaloneUnitSource) bool { return src.Unit.Name() == u.Name() })
		if absent && !held && u.Kind == BackupUnitTenant {
			continue
		}
		src, err := restoreSource(srcs, u)
		if err != nil {
			return nil, err
		}
		if err := requireEmpty(ctx, src); err != nil {
			return nil, err
		}
		targets = append(targets, src)
	}
	if !audit {
		return targets, nil
	}
	// Every unit of the node is a target of a full restore: one the backup
	// does not have would keep its records beside the restored ones.
	for _, listed := range srcs {
		if named[listed.Unit.Name()] {
			continue
		}
		src, err := restoreSource(srcs, listed.Unit)
		if err != nil {
			return nil, err
		}
		if err := requireEmpty(ctx, src); err != nil {
			return nil, err
		}
	}
	return targets, nil
}

// restoreFault is the refusal or failure of unit's restore.
func restoreFault(unit BackupUnit, err error) error {
	return &BackupRestoreError{Err: fmt.Errorf("unit %s: %w", unit.Name(), err)}
}

// checkRestoreUnit refuses a unit no restore can address: the audit trail or
// an unknown kind, a tenant without an ID, and a selection of databases,
// since a unit is restored whole.
func checkRestoreUnit(unit BackupUnit) error {
	switch {
	case unit.Kind != BackupUnitSystem && unit.Kind != BackupUnitTenant:
		return restoreFault(unit, fmt.Errorf("a unit of kind %q cannot be restored", unit.Kind))
	case unit.Kind == BackupUnitTenant && unit.TenantID == "":
		return restoreFault(unit, errors.New("it names no tenant"))
	case len(unit.Databases) > 0:
		return restoreFault(unit, errors.New("a unit is restored whole, not by database"))
	}
	return nil
}

// restoreSource picks the target of unit's restore out of the node's srcs. A
// target whose store or scope is not known is refused.
func restoreSource(srcs []StandaloneUnitSource, unit BackupUnit) (StandaloneUnitSource, error) {
	var found []StandaloneUnitSource
	for _, src := range srcs {
		if src.Unit.Name() == unit.Name() {
			found = append(found, src)
		}
	}
	refuse := func(why string) (StandaloneUnitSource, error) {
		return StandaloneUnitSource{}, restoreFault(unit, errors.New(why))
	}
	switch {
	case len(found) == 0:
		return refuse("the node holds no such unit")
	case len(found) > 1:
		return refuse("the node lists it twice")
	case found[0].Store == nil:
		return refuse("it has no store")
	case hasAnyKeyPrefix(nil, found[0].Exclude):
		return refuse("an empty excluded key prefix leaves out every record")
	case found[0].Unit.SharedStore != unit.SharedStore:
		// A tenant already on the target keeps its own isolation: a unit
		// captured from a tenant whose databases sat elsewhere does not fit.
		return StandaloneUnitSource{}, &RestoreTargetNotEmptyError{Unit: unit.Name()}
	}
	return found[0], nil
}

// requireEmpty refuses a target that holds a record of its own.
func requireEmpty(ctx context.Context, src StandaloneUnitSource) error {
	empty, err := scopeEmpty(ctx, src)
	if err != nil {
		return restoreFault(src.Unit, fmt.Errorf("check that it is empty: %w", err))
	}
	if !empty {
		return &RestoreTargetNotEmptyError{Unit: src.Unit.Name()}
	}
	return nil
}

// scopeEmpty reports whether src's store holds no record of the unit, in any
// database. Records another unit carries (Exclude) do not count. A commit the
// store left pending counts: it is settled first, since the next write would
// apply it, and a store that cannot settle it is not known to be empty.
func scopeEmpty(ctx context.Context, src StandaloneUnitSource) (empty bool, err error) {
	if settler, ok := src.Store.(storage.PendingSettler); ok {
		if err := settler.SettlePending(); err != nil {
			return false, fmt.Errorf("settle its pending commit: %w", err)
		}
	}
	it := src.Store.NewIterator(&storage.IteratorOptions{OnlyKeys: true})
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if !hasAnyKeyPrefix(it.Key(), src.Exclude) {
			return false, nil
		}
	}
	return true, it.Error()
}

// loadUnit writes a store part into the unit in one batch. It holds the
// write fence from the emptiness check to the commit, so no write lands
// between them to be overwritten: one that starts meanwhile waits, and lands
// after the restored records. The batch goes to the store itself, beneath the
// fenced writers. The caller holds p.serial.
func (p *LocalUnitProvider) loadUnit(ctx context.Context, unit BackupUnit, storePart []byte) error {
	release, err := p.fence.Acquire(ctx)
	if err != nil {
		return restoreFault(unit, fmt.Errorf("acquire the restore's write fence: %w", err))
	}
	defer release()
	// A listing made before the fence may be stale: the tenant removed, or
	// its store replaced, and the restored records lost with it; or a tenant
	// created whose records the system unit does not exclude yet.
	srcs, err := p.sources(ctx, nil)
	if err != nil {
		return restoreFault(unit, fmt.Errorf("list the node's backup units under the fence: %w", err))
	}
	src, err := restoreSource(srcs, unit)
	if err != nil {
		return err
	}
	if err := requireEmpty(ctx, src); err != nil {
		return err
	}
	return importUnit(ctx, src, unit, storePart)
}

// importUnit writes a store part into the empty target src of unit, in one
// batch. The caller holds the provider's serial lock and the write fence.
func importUnit(ctx context.Context, src StandaloneUnitSource, unit BackupUnit, storePart []byte) (err error) {
	batch := src.Store.Batch()
	defer func() {
		if cerr := batch.Close(); cerr != nil {
			err = errors.Join(err, restoreFault(unit, fmt.Errorf("close its batch: %w", cerr)))
		}
	}()
	if err := stageStorePart(ctx, src, batch, storePart); err != nil {
		return restoreFault(unit, errors.Join(err, batch.Rollback()))
	}
	if err := batch.Commit(); err != nil {
		return restoreFault(unit, fmt.Errorf("commit its records: %w", err))
	}
	return nil
}

// targetsRestorer is a StandaloneUnitProvider that checks every target of a
// restore and imports into all of them while no other write can land.
type targetsRestorer interface {
	// restoreTargets imports units in their order, behind the audit trail
	// unless trail is nil, and returns how many units it imported. Units and
	// the trail together are a full restore, as for CheckRestoreTargets. It
	// checks no permission: the caller must authorise a restore of every
	// unit, and of the trail.
	restoreTargets(ctx context.Context, units []checkedUnit, trail *checkedUnit) (int, error)
}

var _ targetsRestorer = (*LocalUnitProvider)(nil)

// restoreTargets holds the write fence once, from the last check of every
// target to the last import: what was written to a target before it refuses
// the restore while nothing is imported, and a later write waits until the
// restore is complete. A tenant the node does not hold is created before,
// since the fence holds that write too, and stays, empty, when the restore is
// refused after all. The caller must authorise a restore of every unit, and
// of the trail.
func (p *LocalUnitProvider) restoreTargets(ctx context.Context, units []checkedUnit, trail *checkedUnit) (int, error) {
	targets := make([]BackupUnit, 0, len(units))
	for _, u := range units {
		targets = append(targets, u.unit)
	}
	p.serial.Lock()
	defer p.serial.Unlock()
	// What is refused already now creates no tenant.
	if _, err := p.checkTargets(ctx, targets, trail != nil, true); err != nil {
		return 0, err
	}
	if trail != nil && trail.size > 0 && p.auditPath == "" {
		return 0, errNoTrail()
	}
	if len(targets) > 0 {
		if _, err := p.sources(ctx, targets); err != nil {
			return 0, &BackupRestoreError{Err: fmt.Errorf("create the tenants it restores: %w", err)}
		}
	}
	release, err := p.fence.Acquire(ctx)
	if err != nil {
		return 0, &BackupRestoreError{Err: fmt.Errorf("acquire the restore's write fence: %w", err)}
	}
	defer release()
	srcs, err := p.checkTargets(ctx, targets, trail != nil, false)
	if err != nil {
		return 0, err
	}
	for i, u := range units {
		if err := checkScope(ctx, srcs[i], u); err != nil {
			return 0, err
		}
	}
	if trail != nil && trail.size > 0 {
		data, err := trail.open()
		if err != nil {
			return 0, err
		}
		if err := p.importAudit(data); err != nil {
			return 0, err
		}
	}
	for i, u := range units {
		storePart, err := u.storePart()
		if err != nil {
			return i, err
		}
		if err := importUnit(ctx, srcs[i], u.unit, storePart); err != nil {
			return i, err
		}
	}
	return len(units), nil
}

// checkScope refuses u when it holds a record its target src leaves to
// another unit, which its import would refuse after other units are written.
func checkScope(ctx context.Context, src StandaloneUnitSource, u checkedUnit) error {
	if len(src.Exclude) == 0 {
		return nil
	}
	storePart, err := u.storePart()
	if err != nil {
		return err
	}
	if err := eachRecord(ctx, storePart, func(key, _ []byte) error {
		if hasAnyKeyPrefix(key, src.Exclude) {
			return errForeignRecord()
		}
		return nil
	}); err != nil {
		return restoreFault(u.unit, err)
	}
	return nil
}

// stageStorePart writes every record of a whole unit's store part into
// batch. A record under a prefix another unit carries (Exclude) is refused:
// it would land in that unit, and leaving it out would lose it unnoticed.
func stageStorePart(ctx context.Context, src StandaloneUnitSource, batch storage.Batch, part []byte) error {
	return eachRecord(ctx, part, func(key, val []byte) error {
		if hasAnyKeyPrefix(key, src.Exclude) {
			return errForeignRecord()
		}
		if err := batch.Set(key, val); err != nil {
			return fmt.Errorf("stage a record: %w", err)
		}
		return nil
	})
}

// errForeignRecord is the refusal of a record under a prefix another unit of
// the node carries.
func errForeignRecord() error {
	return errors.New("the backup holds a record that belongs to another unit of the node")
}

// eachRecord calls visit with every record of a store part, in the part's
// order, until visit fails or the part cannot be read.
func eachRecord(ctx context.Context, part []byte, visit func(key, val []byte) error) error {
	for r := bytes.NewReader(part); r.Len() > 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, err := readUvarintBytes(r)
		if err != nil {
			return fmt.Errorf("read a record's key: %w", err)
		}
		val, err := readUvarintBytes(r)
		if err != nil {
			return fmt.Errorf("read a record's value: %w", err)
		}
		if err := visit(key, val); err != nil {
			return err
		}
	}
	return nil
}

// unitPrefixes returns the key prefixes a unit's scope covers, in key order
// and none under another, so a scan of them meets each key once: every key
// when no database is selected. A selected database whose prefixes are not
// known, or cover the whole store, is refused: its records would be left out
// without a word, or every other database's taken with them.
func unitPrefixes(src StandaloneUnitSource) ([][]byte, error) {
	if len(src.Unit.Databases) == 0 {
		return [][]byte{nil}, nil
	}
	if src.DatabasePrefix == nil {
		return nil, fmt.Errorf("unit %s: it has no key prefixes to select databases by", src.Unit.Name())
	}
	var all [][]byte
	for _, db := range src.Unit.Databases {
		prefixes := src.DatabasePrefix(db)
		if len(prefixes) == 0 {
			return nil, fmt.Errorf("unit %s: database %q has no key prefix", src.Unit.Name(), db)
		}
		for _, prefix := range prefixes {
			if len(prefix) == 0 {
				return nil, fmt.Errorf("unit %s: database %q has an empty key prefix", src.Unit.Name(), db)
			}
			all = append(all, prefix)
		}
	}
	slices.SortFunc(all, bytes.Compare)
	// A prefix sorts directly before every prefix under it.
	kept := all[:1]
	for _, prefix := range all[1:] {
		if !bytes.HasPrefix(prefix, kept[len(kept)-1]) {
			kept = append(kept, prefix)
		}
	}
	return kept, nil
}

// prefixUpper is the exclusive end of the range of keys under prefix, nil
// when that range has none.
func prefixUpper(prefix []byte) []byte { return storage.PrefixEnd(prefix) }

// dumpUnit encodes every record of the unit's scope as length-prefixed
// key/value pairs, in key order. It leaves out the records another unit
// carries (Exclude).
func dumpUnit(ctx context.Context, r storage.Reader, src StandaloneUnitSource) ([]byte, error) {
	for _, prefix := range src.Exclude {
		if len(prefix) == 0 {
			return nil, fmt.Errorf("unit %s: an empty excluded key prefix leaves out every record", src.Unit.Name())
		}
	}
	prefixes, err := unitPrefixes(src)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for _, prefix := range prefixes {
		if err := dumpPrefix(ctx, &buf, r, prefix, src.Exclude); err != nil {
			return nil, fmt.Errorf("unit %s: dump its records: %w", src.Unit.Name(), err)
		}
	}
	return buf.Bytes(), nil
}

// dumpPrefix appends to buf the records under prefix that are under none of
// exclude.
func dumpPrefix(ctx context.Context, buf *bytes.Buffer, r storage.Reader, prefix []byte, exclude [][]byte) (err error) {
	it := r.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixUpper(prefix)})
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if hasAnyKeyPrefix(it.Key(), exclude) {
			continue
		}
		writeUvarintBytes(buf, it.Key())
		writeUvarintBytes(buf, it.Value())
	}
	return it.Error()
}

// encodeUnitParts frames a unit's four parts: its store dump, its shard
// snapshot stream, its catalog record, then its vector namespaces. Any may
// be empty.
func encodeUnitParts(storePart, shardPart, catalogPart, vectorPart []byte) []byte {
	var buf bytes.Buffer
	for _, part := range [][]byte{storePart, shardPart, catalogPart, vectorPart} {
		writeUvarintBytes(&buf, part)
	}
	return buf.Bytes()
}

// decodeUnitParts splits what encodeUnitParts framed.
func decodeUnitParts(data []byte) (storePart, shardPart, catalogPart, vectorPart []byte, err error) {
	r := bytes.NewReader(data)
	for _, part := range []struct {
		name string
		into *[]byte
	}{{"store", &storePart}, {"shard", &shardPart}, {"catalog", &catalogPart}, {"vector", &vectorPart}} {
		if *part.into, err = readUvarintBytes(r); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("read the unit's %s part: %w", part.name, err)
		}
	}
	if r.Len() != 0 {
		return nil, nil, nil, nil, errors.New("trailing bytes after the unit's parts")
	}
	return storePart, shardPart, catalogPart, vectorPart, nil
}

// decodeStoreUnit returns the store part of a unit, the only part a unit of
// this node has: one that holds another is refused, since that part would be
// left out without a word.
func decodeStoreUnit(data []byte) ([]byte, error) {
	storePart, shardPart, catalogPart, vectorPart, err := decodeUnitParts(data)
	if err != nil {
		return nil, err
	}
	if len(shardPart)+len(catalogPart)+len(vectorPart) > 0 {
		return nil, errors.New("the backup holds a part the target unit does not have")
	}
	return storePart, nil
}

// checkStoreUnit refuses a unit whose parts or records cannot be read.
func checkStoreUnit(ctx context.Context, data []byte) error {
	storePart, err := decodeStoreUnit(data)
	if err != nil {
		return err
	}
	return eachRecord(ctx, storePart, func(_, _ []byte) error { return nil })
}

// hasAnyKeyPrefix reports whether key is under one of prefixes.
func hasAnyKeyPrefix(key []byte, prefixes [][]byte) bool {
	return slices.ContainsFunc(prefixes, func(p []byte) bool { return bytes.HasPrefix(key, p) })
}

// writeUvarintBytes appends b behind its length.
func writeUvarintBytes(buf *bytes.Buffer, b []byte) {
	var n [binary.MaxVarintLen64]byte
	buf.Write(n[:binary.PutUvarint(n[:], uint64(len(b)))])
	buf.Write(b)
}

// readUvarintBytes reads what writeUvarintBytes appended. A length past the
// end of the data is refused before anything is allocated for it.
func readUvarintBytes(r *bytes.Reader) ([]byte, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if n > uint64(r.Len()) {
		return nil, io.ErrUnexpectedEOF
	}
	out := make([]byte, n)
	_, err = io.ReadFull(r, out)
	return out, err
}

// sortUnits orders units system first, then tenants by ID, then the audit
// trail.
func sortUnits(units []BackupUnit) { slices.SortStableFunc(units, compareUnits) }

// compareUnits is the order of sortUnits.
func compareUnits(a, b BackupUnit) int {
	rank := func(u BackupUnit) int {
		return slices.Index([]BackupUnitKind{BackupUnitSystem, BackupUnitTenant, backupUnitAudit}, u.Kind)
	}
	return cmp.Or(cmp.Compare(rank(a), rank(b)), cmp.Compare(a.TenantID, b.TenantID))
}

// createStandaloneBackup backs up every unit the node holds at one
// consistent point. Each tenant's unit is sealed under a data key of its
// own; the system unit, the audit trail and the manifest are sealed under
// the backup's. Like Capture it checks no permission: the caller must have
// authorised a backup of the whole node.
func (s *BackupService) createStandaloneBackup(ctx context.Context, opts BackupOptions, compression CompressionType) (*BackupInfo, error) {
	if len(opts.ShardIDs) > 0 {
		return nil, &BackupAddressingModeError{Field: "shard_ids", Mode: BackupRunModeStandalone}
	}
	if err := checkStandaloneEncryption(opts); err != nil {
		return nil, err
	}
	start := time.Now()
	id := s.idGen()
	// The backup's key is wrapped before anything is captured, so a bad key
	// reference is refused without pausing the node's writes.
	env, err := s.prepareEnvelope(ctx, opts)
	if err != nil {
		return nil, err
	}

	info := BackupInfo{
		ID:            id,
		Timestamp:     start,
		Status:        BackupStatusRunning,
		Destination:   opts.Destination,
		Compression:   compression,
		Encryption:    EncryptionAES256,
		KeyProviderID: env.providerID,
		Metadata:      opts.Metadata,
	}
	fail := func(err error) (*BackupInfo, error) {
		info.Status = BackupStatusFailed
		info.ErrorMessage = err.Error()
		info.Duration = time.Since(start)
		s.storeBackup(id, &backupEntry{info: info})
		var ce *BackupCreateError
		if errors.As(err, &ce) {
			return &info, err
		}
		return &info, &BackupCreateError{Err: err}
	}

	capture, err := s.units.Capture(ctx, nil)
	if err != nil {
		return fail(err)
	}
	units, artifacts, err := s.sealUnits(ctx, id, opts, env, capture)
	if err != nil {
		return fail(err)
	}

	// The checksum covers the stored bytes in artifact order, as
	// verifyEntry computes it.
	ids := make([]uint64, len(units))
	hasher := sha256.New()
	for i := range units {
		ids[i] = units[i].Artifact
		stored := artifacts[units[i].Artifact]
		info.Size += int64(len(stored))
		// hasher.Write never returns an error per the hash.Hash contract.
		_, _ = hasher.Write(stored)
	}
	sealedManifest, err := sealManifest(env.gcm, &backupManifest{
		FormatVersion: envelopeFormatVersion,
		Algorithm:     manifestAlgorithm,
		ProviderID:    env.providerID,
		KeyRef:        env.keyRef,
		BackupID:      id,
		Destination:   opts.Destination,
		Shards:        buildManifestShards(ids, artifacts),
		RunMode:       BackupRunModeStandalone,
		Units:         units,
		AuditOffset:   capture.AuditOffset,
		WholeNode:     true,
	}, buildManifestAAD(id, opts.Destination, envelopeFormatVersion))
	if err != nil {
		return fail(fmt.Errorf("seal the manifest: %w", err))
	}
	envelope := &BackupEnvelope{
		FormatVersion:  envelopeFormatVersion,
		ProviderID:     env.providerID,
		KeyRef:         env.keyRef,
		WrappedDEK:     env.wrappedDEK,
		SealedManifest: sealedManifest,
	}

	info.ShardCount = len(artifacts)
	info.Checksum = hex.EncodeToString(hasher.Sum(nil))
	info.Status = BackupStatusComplete
	info.Duration = time.Since(start)
	if s.sink == nil {
		s.storeBackup(id, &backupEntry{info: info, shards: artifacts, envelope: envelope})
		return &info, nil
	}
	if err := s.sink.Write(ctx, info, artifacts, envelope); err != nil {
		return fail(fmt.Errorf("write the backup: %w", err))
	}
	s.storeBackup(id, &backupEntry{info: info})
	return &info, nil
}

// restoreStandaloneBackup is RestoreBackup on a standalone node: it imports
// opts.Part of a whole-node backup, the audit trail first, then the system
// unit, then the tenants. It decrypts and decodes every unit of the backup,
// those outside the part too, and checks that every target of the part is
// empty, before it writes anything. No other write lands between that check
// and the last import. An import that fails stops the restore: the result
// counts the units imported until then, and is nil when there are none. It
// checks no permission: the caller must have authorised a restore of the
// whole node.
func (s *BackupService) restoreStandaloneBackup(ctx context.Context, opts RestoreOptions) (*RestoreResult, error) {
	if len(opts.TargetShards) > 0 {
		return nil, &BackupAddressingModeError{Field: "target_shards", Mode: BackupRunModeStandalone}
	}
	if opts.Part < RestorePartAll || opts.Part > RestorePartTenants {
		return nil, &BackupRestoreError{BackupID: opts.BackupID, Err: fmt.Errorf("unknown restore part %d", opts.Part)}
	}
	start := time.Now()
	entry, err := s.loadEntry(ctx, opts.BackupID)
	if err != nil {
		return nil, err
	}
	if opts.ValidateFirst {
		verified, err := s.verifyEntry(entry)
		if err != nil {
			return nil, &BackupRestoreError{BackupID: opts.BackupID, Err: err}
		}
		if !verified.Valid {
			return nil, &BackupChecksumMismatchError{Expected: verified.ExpectedChecksum, Actual: verified.ActualChecksum}
		}
	}
	units, trail, err := s.openStandaloneUnits(ctx, entry, opts)
	if err != nil {
		return nil, err
	}

	var withTrail *checkedUnit
	if opts.Part == RestorePartAll || opts.Part == RestorePartAudit {
		withTrail = &trail
	}
	restore := s.restoreEachTarget
	if r, ok := s.units.(targetsRestorer); ok {
		restore = r.restoreTargets
	}
	restored, err := restore(ctx, units, withTrail)
	if err != nil && restored == 0 {
		return nil, err
	}
	return &RestoreResult{BackupID: opts.BackupID, ShardsRestored: restored, Duration: time.Since(start)}, err
}

// restoreEachTarget is restoreTargets over a provider that has only the
// methods of StandaloneUnitProvider: each target is checked before the first
// import, and again by its own import, but a write that lands between them
// stops the restore there. The caller must authorise a restore of every unit,
// and of the trail.
func (s *BackupService) restoreEachTarget(ctx context.Context, units []checkedUnit, trail *checkedUnit) (int, error) {
	targets := make([]BackupUnit, 0, len(units))
	for _, u := range units {
		targets = append(targets, u.unit)
	}
	if err := s.units.CheckRestoreTargets(ctx, targets, trail != nil); err != nil {
		return 0, err
	}
	if trail != nil {
		data, err := trail.open()
		if err != nil {
			return 0, err
		}
		if err := s.units.RestoreAudit(ctx, data); err != nil {
			return 0, err
		}
	}
	for i, u := range units {
		data, err := u.open()
		if err != nil {
			return i, err
		}
		if err := s.units.RestoreUnit(ctx, u.unit, data); err != nil {
			return i, err
		}
	}
	return len(units), nil
}

// checkedUnit is one unit of a backup, or its audit trail, that was decrypted
// and decoded once. Its payload is not kept, so a restore holds one at a
// time: open decrypts the stored bytes again.
type checkedUnit struct {
	unit BackupUnit
	// size is the length of the payload.
	size int
	open func() ([]byte, error)
}

// storePart decrypts u again and returns its store part.
func (u checkedUnit) storePart() ([]byte, error) {
	data, err := u.open()
	if err != nil {
		return nil, err
	}
	storePart, err := decodeStoreUnit(data)
	if err != nil {
		return nil, restoreFault(u.unit, err)
	}
	return storePart, nil
}

// openStandaloneUnits authenticates, decrypts and decodes every unit of the
// whole-node backup entry, one after the other. One that cannot be read
// refuses a restore of any part: the parts are one restore of the node, and
// the part that holds it would be refused once the others are written. It
// returns the units of opts.Part in the order they are imported, and the
// audit trail, which opens as no data when the backup has none.
func (s *BackupService) openStandaloneUnits(ctx context.Context, entry *backupEntry, opts RestoreOptions) ([]checkedUnit, checkedUnit, error) {
	id := entry.info.ID
	trail := checkedUnit{unit: BackupUnit{Kind: backupUnitAudit}, open: func() ([]byte, error) { return nil, nil }}
	if err := checkEncryptionConsistency(entry); err != nil {
		return nil, trail, err
	}
	if entry.envelope == nil {
		// Only a raft node writes a backup without encryption.
		return nil, trail, &BackupRunModeMismatchError{BackupID: id, BackupMode: BackupRunModeRaft, NodeMode: BackupRunModeStandalone}
	}
	gcm, manifest, err := s.resolveManifest(ctx, entry, opts.DecryptionKeyRef)
	if err != nil {
		return nil, trail, err
	}
	if manifest.RunMode != BackupRunModeStandalone {
		return nil, trail, &BackupRunModeMismatchError{BackupID: id, BackupMode: manifest.RunMode, NodeMode: BackupRunModeStandalone}
	}
	if !manifest.WholeNode {
		return nil, trail, &BackupNotWholeNodeError{BackupID: id}
	}
	if err := checkWholeNodeUnits(manifest); err != nil {
		return nil, trail, err
	}

	units := make([]checkedUnit, 0, len(manifest.Units))
	for _, mu := range manifest.Units {
		if err := ctx.Err(); err != nil {
			return nil, trail, &BackupRestoreError{BackupID: id, Err: err}
		}
		u, err := s.openStandaloneUnit(ctx, entry, gcm, mu, opts.DecryptionKeyRef)
		if err != nil {
			return nil, trail, err
		}
		if mu.Kind == backupUnitAudit {
			trail = u
			continue
		}
		units = append(units, u)
	}
	if int64(trail.size) != manifest.AuditOffset {
		return nil, trail, &BackupManifestInvalidError{BackupID: id}
	}
	units = unitsOfPart(units, opts.Part)
	slices.SortFunc(units, func(a, b checkedUnit) int { return compareUnits(a.unit, b.unit) })
	return units, trail, nil
}

// openStandaloneUnit checks the stored bytes of the unit mu against their
// digest, then decrypts them, a tenant's unit under its own data key, any
// other under gcm, the backup's, and decodes them.
func (s *BackupService) openStandaloneUnit(ctx context.Context, entry *backupEntry, gcm cipher.AEAD, mu backupManifestUnit, keyRef string) (checkedUnit, error) {
	id := entry.info.ID
	fail := func(err error) error {
		return &BackupVerificationFailedError{BackupID: id, ShardID: mu.Artifact, Err: err}
	}
	stored, ok := entry.shards[mu.Artifact]
	if !ok {
		return checkedUnit{}, fail(&BackupShardNotFoundError{BackupID: id, ShardID: mu.Artifact})
	}
	if actual := shardDigest(stored); actual != mu.Digest {
		return checkedUnit{}, fail(&BackupChecksumMismatchError{Expected: mu.Digest, Actual: actual})
	}
	if mu.Kind == BackupUnitTenant {
		envelope := *entry.envelope
		envelope.WrappedDEK = mu.WrappedDEK
		var err error
		if gcm, err = s.resolveDEK(ctx, &backupEntry{info: entry.info, envelope: &envelope}, keyRef); err != nil {
			return checkedUnit{}, err
		}
	}
	u := checkedUnit{unit: BackupUnit{Kind: mu.Kind, TenantID: mu.TenantID}, open: func() ([]byte, error) {
		plain, err := decryptShard(gcm, buildShardAAD(id, entry.info.Destination, mu.Artifact, entry.envelope.FormatVersion), stored)
		if err != nil {
			return nil, fail(err)
		}
		return plain, nil
	}}
	plain, err := u.open()
	if err != nil {
		return checkedUnit{}, err
	}
	if mu.Kind != backupUnitAudit {
		if err := checkStoreUnit(ctx, plain); err != nil {
			return checkedUnit{}, fail(err)
		}
	}
	u.size = len(plain)
	return u, nil
}

// checkWholeNodeUnits refuses a manifest whose units are not those of a
// whole node: the system unit, and at most one of each tenant and of the
// audit trail.
func checkWholeNodeUnits(manifest *backupManifest) error {
	named := make(map[string]bool, len(manifest.Units))
	for _, mu := range manifest.Units {
		unit := BackupUnit{Kind: mu.Kind, TenantID: mu.TenantID}
		if named[unit.Name()] || (mu.Kind != backupUnitAudit && checkRestoreUnit(unit) != nil) {
			return &BackupManifestInvalidError{BackupID: manifest.BackupID}
		}
		named[unit.Name()] = true
	}
	if !named[BackupUnit{Kind: BackupUnitSystem}.Name()] {
		return &BackupManifestInvalidError{BackupID: manifest.BackupID}
	}
	return nil
}

// unitsOfPart keeps the units a restore of part imports. The audit trail is
// not among them.
func unitsOfPart(units []checkedUnit, part RestorePart) []checkedUnit {
	return slices.DeleteFunc(slices.Clone(units), func(u checkedUnit) bool {
		switch part {
		case RestorePartAll:
			return false
		case RestorePartSystem:
			return u.unit.Kind != BackupUnitSystem
		case RestorePartTenants:
			return u.unit.Kind != BackupUnitTenant
		default:
			return true
		}
	})
}

// checkStandaloneEncryption refuses a standalone backup that would not be
// encrypted under a key the caller names.
func checkStandaloneEncryption(opts BackupOptions) error {
	switch opts.Encryption {
	case EncryptionAES256:
		if opts.KeyRef == "" {
			return &BackupEncryptionKeyRequiredError{}
		}
	case "":
		if opts.KeyRef == "" {
			return &BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}
		}
	case EncryptionNone:
		return &BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}
	default:
		return &BackupInvalidEncryptionError{Encryption: string(opts.Encryption)}
	}
	return nil
}

// sealUnits encrypts each captured unit, and the audit trail behind them
// when the node had one, as the artifacts of backup id. env is the backup's
// own envelope. The units it returns are in artifact order.
func (s *BackupService) sealUnits(ctx context.Context, id string, opts BackupOptions, env *envelopeSetup, capture *StandaloneCapture) ([]backupManifestUnit, map[uint64][]byte, error) {
	captured := slices.Clone(capture.Units)
	if capture.AuditOffset > 0 {
		captured = append(captured, StandaloneUnitCapture{Unit: BackupUnit{Kind: backupUnitAudit}, Data: capture.Audit})
	}
	units := make([]backupManifestUnit, 0, len(captured))
	artifacts := make(map[uint64][]byte, len(captured))
	for i, uc := range captured {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		unit := backupManifestUnit{Kind: uc.Unit.Kind, TenantID: uc.Unit.TenantID, Databases: uc.Listed, Artifact: uint64(i)}
		key := env
		if uc.Unit.Kind == BackupUnitTenant {
			var err error
			if key, err = s.prepareEnvelope(ctx, opts); err != nil {
				return nil, nil, fmt.Errorf("unit %s: make its key: %w", uc.Unit.Name(), err)
			}
			unit.WrappedDEK = key.wrappedDEK
		}
		stored, err := encryptShard(key.gcm, buildShardAAD(id, opts.Destination, unit.Artifact, envelopeFormatVersion), uc.Data)
		if err != nil {
			return nil, nil, fmt.Errorf("unit %s: encrypt it: %w", uc.Unit.Name(), err)
		}
		unit.Digest = shardDigest(stored)
		units = append(units, unit)
		artifacts[unit.Artifact] = stored
	}
	return units, artifacts, nil
}
