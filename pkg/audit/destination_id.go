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

package audit

import (
	"fmt"
	"strconv"
)

// IdentifiedDestination is a trail that names itself with an identifier
// stable across restarts and nodes of one configuration, such as "slog",
// "file:<path>" or "replicated".
type IdentifiedDestination interface {
	DestinationID() string
}

// DestinationID is l's stable identifier: its own DestinationID when it
// names itself, else its Go type. A nil l has none.
func DestinationID(l AuditLogger) string {
	if l == nil {
		return ""
	}
	if d, ok := l.(IdentifiedDestination); ok {
		return d.DestinationID()
	}
	return fmt.Sprintf("%T", l)
}

// DestinationIDs returns the stable identifier of each trail, in order. A
// trail whose identifier an earlier trail already carries gets "#2", "#3"
// and so on appended, so every returned identifier is unique. It is what a
// caller keys per-destination delivery state by, instead of a position in
// the sink list, which a sink configuration change or another node reorders
// (go-qrdb#1783).
func DestinationIDs(trails []AuditLogger) []string {
	ids := make([]string, len(trails))
	seen := make(map[string]int, len(trails))
	for i, t := range trails {
		id := DestinationID(t)
		seen[id]++
		if n := seen[id]; n > 1 {
			id += "#" + strconv.Itoa(n)
		}
		ids[i] = id
	}
	return ids
}

// DestinationID names the slog sink.
func (s *SlogSink) DestinationID() string { return "slog" }

// DestinationID names the in-memory ring buffer.
func (r *RingBuffer) DestinationID() string { return "ring" }

// DestinationID names the no-op sink.
func (n *NoopLogger) DestinationID() string { return "noop" }

// DestinationID names the chain file by its path.
func (l *ChainFileLogger) DestinationID() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return "file:" + l.path
}
