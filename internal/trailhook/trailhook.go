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

// Package trailhook holds the snapshot of the audit trail pkg/audit lends to
// a backup and to no one else. pkg/audit registers the function in its init;
// it imports this package, so this package imports nothing of pkg/audit.
package trailhook

import "errors"

// ErrNotRegistered is the answer of Snapshot in a program that does not link
// pkg/audit.
var ErrNotRegistered = errors.New("no audit trail snapshot function is registered")

// Trail is the audit trail at one point: every file of its rotation set,
// open, and the offset the active one had reached.
type Trail interface {
	// Read returns the records of the snapshot as one trail file: the
	// archives in order, then the active file up to its offset. An archive's
	// closing chain-anchor is left out, since the record after it continues
	// the chain from before the anchor.
	Read() ([]byte, error)
	// Close closes the files. A second Close reports them closed.
	Close() error
}

// take is the registered snapshot function, nil when there is none.
var take func(path string) (Trail, error)

// Register makes fn the function Snapshot calls. It is for an init function:
// it must not run at the same time as Snapshot.
func Register(fn func(path string) (Trail, error)) { take = fn }

// Snapshot takes the snapshot of the trail whose active file is path. When a
// logger in this process writes that trail, the snapshot is taken under its
// lock, so no rotation or append is half done in it. It is nil, without an
// error, when nothing was written there yet, and ErrNotRegistered when no
// function is registered.
func Snapshot(path string) (Trail, error) {
	if take == nil {
		return nil, ErrNotRegistered
	}
	return take(path)
}
