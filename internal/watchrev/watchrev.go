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

// Package watchrev carries what qrdb's etcd listener asks of a watch that no
// native watch caller can ask: a watch whose client reads revisions as
// watermarks. Such a watch is handed every revision's events in one response
// (split only by its fragment limit), and it is cancelled when a snapshot
// recovery replaces the store under it, since its progress responses vouch
// for every revision below them and it may have missed changes across the
// recovery. Being internal, none of it is part of the watch package's public
// surface. Package watch sets Stream and Asked when it is initialized.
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
