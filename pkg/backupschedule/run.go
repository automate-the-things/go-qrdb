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

// runKeyPrefix holds the run records, one per slot, at
// "__sys:backup_runs/{schedule}/{due, RFC 3339 in UTC}". The due time has a
// fixed width, so key order within a schedule is time order.
const runKeyPrefix = kvstore.ReservedPrefixSystem + "backup_runs/"

// State is where a run stands.
type State string

const (
	// StateRunning is a run that has started and has no result. Under a
	// lapsed lock it is the run another member takes over.
	StateRunning State = "running"

	// StateDone is a run that wrote its capture.
	StateDone State = "done"

	// StateFailed is a run that ended without a capture; Run.Reason says why.
	StateFailed State = "failed"

	// StateDeleted is a run whose capture was deleted since.
	StateDeleted State = "deleted"
)

// Finished reports whether the slot has had its run, so no member runs it
// again.
func (s State) Finished() bool {
	return s == StateDone || s == StateFailed || s == StateDeleted
}

// Run is the record of one run of a schedule: one per slot.
type Run struct {
	// Schedule is the schedule's name.
	Schedule string `json:"schedule"`

	// Due is the slot the run is for.
	Due time.Time `json:"due"`

	// Member is the node ID of the member that runs it.
	Member string `json:"member"`

	// FencingToken is the token of the lock Member held when it wrote the
	// record.
	FencingToken int64 `json:"fencing_token"`

	// State is where the run stands.
	State State `json:"state"`

	// BackupID names the capture, and Checksum is the one the capture
	// returned when it was written. The destination does not hold this copy,
	// so an alteration there cannot change it.
	BackupID string `json:"backup_id,omitempty"`
	Checksum string `json:"checksum,omitempty"`

	// Verified is true while the last verification from the destination
	// passed, and VerifiedAt is when that verification ran. Only a verified
	// capture counts for retention.
	Verified   bool      `json:"verified"`
	VerifiedAt time.Time `json:"verified_at,omitzero"`

	// Reason says why the run or its verification failed.
	Reason string `json:"reason,omitempty"`
}

// schedulePrefix returns the prefix of a schedule's records. It refuses a
// name that is empty or holds the separator: its records would lie among
// another schedule's.
func schedulePrefix(schedule string) (string, error) {
	if schedule == "" || strings.Contains(schedule, "/") {
		return "", &runError{field: "schedule", value: schedule}
	}
	return runKeyPrefix + schedule + "/", nil
}

// runKey returns the key of the record of a schedule's slot.
func runKey(schedule string, due time.Time) (string, error) {
	prefix, err := schedulePrefix(schedule)
	if err != nil {
		return "", err
	}
	if due.IsZero() {
		return "", &runError{field: "due", value: due.String()}
	}
	return prefix + due.UTC().Format(time.RFC3339), nil
}

// encodeRun returns the key and the stored bytes of a run. Equal runs have
// equal bytes, which is what Store.Update compares, so the times are stored
// in UTC whatever location they carry.
func encodeRun(run Run) (string, []byte, error) {
	key, err := runKey(run.Schedule, run.Due)
	if err != nil {
		return "", nil, err
	}
	if run.State != StateRunning && !run.State.Finished() {
		return "", nil, &runError{field: "state", value: string(run.State)}
	}
	run.Due = run.Due.UTC()
	run.VerifiedAt = run.VerifiedAt.UTC()
	value, err := json.Marshal(run)
	return key, value, err
}

// decodeRun reads the record stored at key. It refuses one that does not
// belong there or that no member could have written.
func decodeRun(key string, value []byte) (Run, error) {
	var run Run
	if err := json.Unmarshal(value, &run); err != nil {
		return Run{}, err
	}
	want, _, err := encodeRun(run)
	if err != nil {
		return Run{}, err
	}
	if want != key {
		return Run{}, &runError{field: "key", value: key}
	}
	return run, nil
}
