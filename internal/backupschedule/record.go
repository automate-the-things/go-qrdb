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

package backupschedule

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// runPrefix is where the run records are kept, one per slot, at
// <schedule>/<kind>/<due>.
const runPrefix = kvstore.ReservedPrefixSystem + "backup_runs/"

// runKind is what a run does.
type runKind string

const (
	runCapture     runKind = "capture"
	runVerify      runKind = "verify"
	runRestoreTest runKind = "restore-test"
)

// claim returns the claim a record of this kind is written under, and false
// for a kind that does not exist.
func (k runKind) claim() (claimName, bool) {
	switch k {
	case runCapture, runVerify:
		return claimCapture, true
	case runRestoreTest:
		return claimRestoreTest, true
	default:
		return "", false
	}
}

// runState is how far a run is.
type runState string

const (
	runRunning runState = "running"
	runDone    runState = "done"
	runFailed  runState = "failed"
)

// shardKind says what a shard holds.
type shardKind string

const (
	shardSystem   shardKind = "system"
	shardDatabase shardKind = "database"
)

// captureState is how far one capture of a run is.
type captureState string

const (
	captureWriting  captureState = "writing"
	captureWritten  captureState = "written"
	captureVerified captureState = "verified"
	captureAltered  captureState = "altered"
	captureDeleting captureState = "deleting"
	captureDeleted  captureState = "deleted"
)

// run is the work of one slot of one schedule, on one or more members. The
// schedule, the kind and the due time are its key and are not repeated in the
// stored value.
type run struct {
	Schedule string    `json:"-"`
	Kind     runKind   `json:"-"`
	Due      time.Time `json:"-"`

	State runState `json:"state"`
	// Shards are the shards asked for.
	Shards []runShard `json:"shards,omitempty"`
	// Captures has one entry per capture: several where no member holds every
	// shard.
	Captures []capture `json:"captures,omitempty"`
	// Reason is why the run failed.
	Reason string `json:"reason,omitempty"`
	// Attempts is how often the run was tried.
	Attempts int `json:"attempts,omitempty"`
	// Missed is how many earlier slots the run stands for.
	Missed int `json:"missed,omitempty"`
}

// runShard is one shard a run was asked for.
type runShard struct {
	ID   uint64    `json:"id"`
	Kind shardKind `json:"kind"`
}

// capture is one backup at the destination.
type capture struct {
	BackupID string   `json:"backup_id"`
	Member   string   `json:"member"`
	Shards   []uint64 `json:"shards"`
	// Checksum is the one the backup service returned when it wrote the
	// capture. The destination does not hold this copy of it.
	Checksum string       `json:"checksum,omitempty"`
	Started  time.Time    `json:"started,omitzero"`
	Ended    time.Time    `json:"ended,omitzero"`
	State    captureState `json:"state"`
}

// holdsCapture reports whether the destination may still hold a capture of
// this run. Only a deleted one is known to be gone.
func (r *run) holdsCapture() bool {
	for i := range r.Captures {
		if r.Captures[i].State != captureDeleted {
			return true
		}
	}
	return false
}

// validate refuses a record whose states the readers of the records do not
// know. The key's parts are checked by runKey.
func (r *run) validate() error {
	switch r.State {
	case runRunning, runDone, runFailed:
	default:
		return &recordError{field: "state", reason: "is not known"}
	}
	for i := range r.Shards {
		switch r.Shards[i].Kind {
		case shardSystem, shardDatabase:
		default:
			return &recordError{field: "shard kind", reason: "is not known"}
		}
	}
	for i := range r.Captures {
		switch r.Captures[i].State {
		case captureWriting, captureWritten, captureVerified, captureAltered, captureDeleting, captureDeleted:
		default:
			return &recordError{field: "capture state", reason: "is not known"}
		}
		if r.Captures[i].BackupID == "" {
			return &recordError{field: "backup ID", reason: "is empty"}
		}
	}
	return nil
}

// runsPrefix returns the prefix of the records of one schedule and kind.
func runsPrefix(schedule string, kind runKind) (string, error) {
	if schedule == "" || strings.Contains(schedule, "/") {
		return "", &recordError{field: "schedule", reason: "is empty or contains a slash"}
	}
	if _, ok := kind.claim(); !ok {
		return "", &recordError{field: "kind", reason: "is not known"}
	}
	return runPrefix + schedule + "/" + string(kind) + "/", nil
}

// runKey returns the key of one record. A due time that its key would not give
// back exactly is refused: two slots would share one record.
func runKey(schedule string, kind runKind, due time.Time) (string, error) {
	prefix, err := runsPrefix(schedule, kind)
	if err != nil {
		return "", err
	}
	text := due.UTC().Format(time.RFC3339)
	back, err := time.Parse(time.RFC3339, text)
	if err != nil || due.IsZero() || !back.Equal(due) {
		return "", &recordError{field: "due time", reason: "is not a whole second of a year from 1 to 9999"}
	}
	return prefix + text, nil
}

// encodeRun returns the stored value of r.
func encodeRun(r *run) ([]byte, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	return json.Marshal(r)
}

// decodeRun reads the record of one schedule and kind stored under prefix+due.
func decodeRun(schedule string, kind runKind, due string, value []byte) (run, error) {
	var r run
	if err := json.Unmarshal(value, &r); err != nil {
		return run{}, err
	}
	at, err := time.Parse(time.RFC3339, due)
	if err != nil {
		return run{}, err
	}
	if err := r.validate(); err != nil {
		return run{}, err
	}
	r.Schedule, r.Kind, r.Due = schedule, kind, at.UTC()
	return r, nil
}
