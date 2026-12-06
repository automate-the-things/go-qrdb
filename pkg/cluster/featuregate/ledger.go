// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package featuregate

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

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
// The ledger closes that window. A gate writes a feature here before it
// enables the feature on this node (Gate.adopt, Gate.activate), and a
// clustered node checks the ledger with CheckLedger before it starts any
// Raft shard: a binary that lacks a feature this node has seen activated
// refuses to start with *UnsupportedFeatureError before its state machine
// is handed a single entry, and the entries stay in the log for a binary
// that implements them.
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

// ledger is the file's content.
type ledger struct {
	Activated []feature.Feature `json:"activated"`
}

// ReadLedger returns the features the ledger under dir records as
// activated, sorted. A data directory without a ledger records none.
func ReadLedger(dir string) ([]feature.Feature, error) {
	path := filepath.Join(dir, LedgerFile)
	data, err := os.ReadFile(path) // #nosec G304 -- the node's own data directory
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, &LedgerError{Op: "read", Path: path, Err: err}
	}
	var l ledger
	if err := json.Unmarshal(data, &l); err != nil {
		return nil, &LedgerError{Op: "decode", Path: path, Err: err}
	}
	slices.Sort(l.Activated)
	return slices.Compact(l.Activated), nil
}

// CheckLedger refuses, with *UnsupportedFeatureError, a binary that lacks a
// feature the ledger under dir records as activated. A node calls it before
// it starts any Raft shard; see LedgerFile.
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

// RecordActivated adds features to the ledger under dir and returns once
// the ledger is durable: the new content is written to a temporary file,
// synced, renamed over the ledger and the directory synced. Callers
// serialise their calls on one dir.
func RecordActivated(dir string, features ...feature.Feature) error {
	if len(features) == 0 {
		return nil
	}
	have, err := ReadLedger(dir)
	if err != nil {
		return err
	}
	merged := slices.Clone(have)
	for _, f := range features {
		if !slices.Contains(merged, f) {
			merged = append(merged, f)
		}
	}
	if len(merged) == len(have) {
		// Every feature is in the visible file, but an earlier call may
		// have renamed it into place and then failed to sync the
		// directory: acknowledge only once the rename is durable.
		return syncLedgerDir(dir)
	}
	slices.Sort(merged)
	data, err := json.Marshal(ledger{Activated: merged})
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
	d, err := os.Open(dir) // #nosec G304 -- the node's own data directory
	if err != nil {
		return &LedgerError{Op: "open directory of", Path: path, Err: err}
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return &LedgerError{Op: "sync directory of", Path: path, Err: err}
	}
	return nil
}
