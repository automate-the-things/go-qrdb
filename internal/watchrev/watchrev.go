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

// Package watchrev carries what qrdb asks of package watch that no other caller
// can ask.
//
// Its etcd listener asks for a watch whose client reads revisions as
// watermarks. Such a watch is handed every revision's events in one response
// (split only by its fragment limit), and it is cancelled when a snapshot
// recovery replaces the store under it, since its progress responses vouch
// for every revision below them and it may have missed changes across the
// recovery.
//
// The owner of a store's hub asks for it to be closed with a reason
// (CloseHub), so that a watch open on a store that goes away says why.
//
// Being internal, none of it is part of the watch package's public surface.
// Package watch sets Stream, Asked and CloseHub when it is initialized.
package watchrev

import (
	"errors"
	"fmt"
)

// Stream is the watch.WatchOption that makes a watch a revision stream.
// Package watch sets it at init; every importer of watch sees it set.
var Stream any

// Asked reports whether a resolved watch.WatchOptions carries Stream.
// Package watch sets it at init.
var Asked func(opts any) bool

// CloseHub closes a *watch.Hub with a reason: a watch open on it ends with
// cause in its Err, and one asked for afterwards is refused with cause. Any
// other hub is closed without it. Package watch sets it at init.
var CloseHub func(hub interface{ Close() }, cause error)

// ErrRecovered ends a revision-stream watch none of whose keys was compacted
// when a snapshot recovery replaced the store under it: its client can watch
// again from the last revision it received.
var ErrRecovered = errors.New("qrdb/watch: store recovered from a snapshot; watch again from the last revision received")

// ErrStreamUnset reports that Stream is not the option type its caller asked
// for: package watch did not set it at init, or set it to another type. A
// caller that sees it cannot make a revision-stream watch.
var ErrStreamUnset = errors.New("qrdb/watch: revision-stream watch option not set")

// StreamAs returns Stream as T, the watch.WatchOption type its caller names
// (watchrev cannot import watch). It returns ErrStreamUnset when Stream is
// nil or is not a T.
func StreamAs[T any]() (T, error) {
	opt, ok := Stream.(T)
	if !ok {
		var zero T
		return zero, fmt.Errorf("%w: have %T, want %T", ErrStreamUnset, Stream, zero)
	}
	return opt, nil
}
