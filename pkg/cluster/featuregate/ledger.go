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

package featuregate

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// LedgerFile is the activation ledger's name under a node's data directory.
//
// The ledger is the node's durable record of every feature its gate has
// seen activated cluster-wide. The activations themselves are replicated
// state on the system shard, which a node reads only once its replica of
// that shard has started and caught up; by then the replica has applied
// the log it holds, including commands of an activated feature. A binary
// that lacks such a feature cannot apply those commands: its state machine
// refuses each as an absent capability, records the refusal as the entry's
// result and advances its applied index, so the replica no longer holds
// the writes every other replica holds at that index, and the binary that
// replaces it never applies them (rolling-upgrades clause (3): never a
// divergence).
//
// The ledger closes that window. It holds each feature in one of two
// states:
//
//   - prepared ("prepared"): written (synced) before the node announces
//     under RecordedPrefix, which the cluster's decision waits for. A
//     prepared entry refuses nothing: the activation may never commit (a
//     member rolled back, the decision went the other way), and rollback
//     from N+1 to N stays possible until it does (rolling-upgrades clause
//     (4)).
//   - committed ("activated"): written only once the node has read the
//     feature's decision record (DecisionPrefix) as activated, or the
//     activation key under ActivationPrefix that follows it, and before
//     the gate enables the feature on this node (Gate.adopt,
//     Gate.activate).
//
// A clustered node checks the ledger with CheckLedger before it starts any
// Raft shard: a binary that lacks a committed feature refuses to start
// with *UnsupportedFeatureError naming it, before its state machine is
// handed a single entry, and the entries stay in the log for a binary
// that implements them. Committed features stay in the "activated" field,
// so a binary that reads only that field refuses exactly the committed
// ones and starts on a ledger that holds a feature only as prepared.
const LedgerFile = "feature-activations.json"

// LedgerError reports an activation ledger that cannot be read or written.
type LedgerError struct {
	// Op is the operation that failed.
	Op string
	// Path is the ledger file.
	Path string
	// Err is the underlying error.
	Err error
}

func (e *LedgerError) Error() string {
	return "featuregate: " + e.Op + " activation ledger " + e.Path + ": " + e.Err.Error()
}

func (e *LedgerError) Unwrap() error { return e.Err }

// ledger is the file's content. Activated holds the committed features,
// Prepared the features prepared and not committed.
type ledger struct {
	Activated []feature.Feature `json:"activated"`
	Prepared  []feature.Feature `json:"prepared,omitempty"`
}

// readLedger returns the ledger under dir, each list sorted without
// duplicates and a committed feature never also prepared. A data directory
// without a ledger records nothing.
func readLedger(dir string) (ledger, error) {
	path := filepath.Join(dir, LedgerFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return ledger{}, nil
	}
	if err != nil {
		return ledger{}, &LedgerError{Op: "read", Path: path, Err: err}
	}
	var l ledger
	if err := json.Unmarshal(data, &l); err != nil {
		return ledger{}, &LedgerError{Op: "decode", Path: path, Err: err}
	}
	slices.Sort(l.Activated)
	l.Activated = slices.Compact(l.Activated)
	l.Prepared = slices.DeleteFunc(l.Prepared, func(f feature.Feature) bool {
		return slices.Contains(l.Activated, f)
	})
	slices.Sort(l.Prepared)
	l.Prepared = slices.Compact(l.Prepared)
	return l, nil
}

// ReadLedger returns the features the ledger under dir records as
// committed, sorted. A data directory without a ledger records none.
func ReadLedger(dir string) ([]feature.Feature, error) {
	l, err := readLedger(dir)
	return l.Activated, err
}

// ReadPrepared returns the features the ledger under dir records as
// prepared and not committed, sorted.
func ReadPrepared(dir string) ([]feature.Feature, error) {
	l, err := readLedger(dir)
	return l.Prepared, err
}

// CheckLedger refuses, with *UnsupportedFeatureError naming the feature, a
// binary that lacks a feature the ledger under dir records as committed. A
// feature recorded only as prepared refuses nothing. A node calls it
// before it starts any Raft shard; see LedgerFile.
func CheckLedger(dir string) error {
	features, err := ReadLedger(dir)
	if err != nil {
		return err
	}
	for _, f := range features {
		if !slices.Contains(supported, f) {
			return &UnsupportedFeatureError{Feature: f}
		}
	}
	return nil
}

// RecordCommitted records features as committed in the ledger under dir
// (moving any out of prepared) and returns once the ledger is durable: the
// new content is written to a temporary file, synced, renamed over the
// ledger and the directory synced. A binary that lacks a committed
// feature then refuses to start (CheckLedger). Callers serialise their
// calls on one dir.
func RecordCommitted(dir string, features ...feature.Feature) error {
	return recordLedgerState(dir, true, features)
}

// DataLedger records the data features (IsDataFeature) written to one data
// directory in its activation ledger, each the first time its data is
// written: the seam of a node without a feature gate (SPEC row
// feature-data-manifest). A gated node records a feature when its cluster
// activates it instead. Every DataLedger of the process serialises its
// RecordCommitted calls with the others' (dataLedgerMu), so several hosts of
// one node -- its system shard's and its tenants' -- may each hold one on the
// node's directory; it is safe for concurrent use.
type DataLedger struct {
	dir      string
	recorded sync.Map // feature.Feature -> struct{}, durable in the ledger
}

// dataLedgerMu serialises the ledger writes of every DataLedger: a record
// reads the file, adds its feature and replaces it, so two at once on one
// directory would lose one of them. A feature is recorded once per DataLedger,
// so the lock is not on a write path.
var dataLedgerMu sync.Mutex

// NewDataLedger returns the DataLedger of the data directory dir.
func NewDataLedger(dir string) *DataLedger {
	return &DataLedger{dir: dir}
}

// Record commits f to the ledger and returns once the record is durable, so
// a caller acknowledges no write of f's data before a binary that lacks f
// refuses the directory (CheckLedger). After the first success it returns
// at once. A feature this binary does not implement is refused with
// *UnsupportedFeatureError and not recorded, since the binary would then
// refuse its own directory; a failed record returns the *LedgerError, and
// the caller refuses the write.
func (l *DataLedger) Record(f feature.Feature) error {
	if _, ok := l.recorded.Load(f); ok {
		return nil
	}
	if !slices.Contains(supported, f) {
		return &UnsupportedFeatureError{Feature: f}
	}
	dataLedgerMu.Lock()
	defer dataLedgerMu.Unlock()
	if _, ok := l.recorded.Load(f); ok {
		return nil
	}
	if err := RecordCommitted(l.dir, f); err != nil {
		return err
	}
	l.recorded.Store(f, struct{}{})
	return nil
}

// RecordPrepared records features as prepared in the ledger under dir,
// durably as RecordCommitted does; a feature already committed stays
// committed. A prepared entry refuses no binary. Callers serialise their
// calls on one dir.
func RecordPrepared(dir string, features ...feature.Feature) error {
	return recordLedgerState(dir, false, features)
}

// ClearPrepared removes features from the ledger's prepared list under dir,
// durably as RecordCommitted does, so that an older binary starts on the
// data directory as if the features had never been prepared. A committed
// feature stays committed. Callers serialise their calls on one dir.
func ClearPrepared(dir string, features ...feature.Feature) error {
	have, err := readLedger(dir)
	if err != nil {
		return err
	}
	next := slices.DeleteFunc(slices.Clone(have.Prepared), func(p feature.Feature) bool {
		return slices.Contains(features, p)
	})
	if len(next) == len(have.Prepared) {
		return nil
	}
	activated := have.Activated
	if activated == nil {
		activated = []feature.Feature{}
	}
	data, err := json.Marshal(ledger{Activated: activated, Prepared: next})
	if err != nil {
		return &LedgerError{Op: "encode", Path: filepath.Join(dir, LedgerFile), Err: err}
	}
	return writeLedger(dir, data)
}

// recordLedgerState adds features to the ledger's committed list, or to
// its prepared list, and makes the ledger durable.
func recordLedgerState(dir string, committed bool, features []feature.Feature) error {
	if len(features) == 0 {
		return nil
	}
	have, err := readLedger(dir)
	if err != nil {
		return err
	}
	next := ledger{Activated: slices.Clone(have.Activated), Prepared: slices.Clone(have.Prepared)}
	for _, f := range features {
		switch {
		case slices.Contains(next.Activated, f):
		case committed:
			next.Activated = append(next.Activated, f)
			next.Prepared = slices.DeleteFunc(next.Prepared, func(p feature.Feature) bool { return p == f })
		case !slices.Contains(next.Prepared, f):
			next.Prepared = append(next.Prepared, f)
		}
	}
	if slices.Equal(next.Activated, have.Activated) && slices.Equal(next.Prepared, have.Prepared) {
		// Every feature is in the visible file, but an earlier call may
		// have renamed it into place and then failed to sync the
		// directory: acknowledge only once the rename is durable.
		return syncLedgerDir(dir)
	}
	slices.Sort(next.Activated)
	slices.Sort(next.Prepared)
	if next.Activated == nil {
		next.Activated = []feature.Feature{}
	}
	data, err := json.Marshal(next)
	if err != nil {
		return &LedgerError{Op: "encode", Path: filepath.Join(dir, LedgerFile), Err: err}
	}
	return writeLedger(dir, data)
}

// writeLedger replaces the ledger under dir with data, durably.
func writeLedger(dir string, data []byte) error {
	path := filepath.Join(dir, LedgerFile)
	fail := func(op string, err error) error { return &LedgerError{Op: op, Path: path, Err: err} }
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fail("create directory for", err)
	}
	tmp, err := os.CreateTemp(dir, LedgerFile+".tmp-*")
	if err != nil {
		return fail("create", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fail("write", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fail("sync", err)
	}
	if err := tmp.Close(); err != nil {
		return fail("close", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fail("replace", err)
	}
	return syncLedgerDir(dir)
}

// syncLedgerDir makes the ledger's rename in dir durable. It is a variable so
// a test can fail the directory sync on the real write and retry paths.
var syncLedgerDir = func(dir string) error {
	path := filepath.Join(dir, LedgerFile)
	d, err := os.Open(dir)
	if err != nil {
		return &LedgerError{Op: "open directory of", Path: path, Err: err}
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return &LedgerError{Op: "sync directory of", Path: path, Err: err}
	}
	return nil
}
