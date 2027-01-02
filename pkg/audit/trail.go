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

import "path/filepath"

// DefaultTrailFile is the compliance trail's file name under a node's data
// directory: qrdbd's, and the desktop embedded server's when it keeps one.
const DefaultTrailFile = "audit-events.ndjson"

// TrailRingSize is how many recent events a node's compliance trail keeps in
// memory for queries.
const TrailRingSize = 10000

// OpenTrail opens a node's compliance trail: the hash-chained file at path,
// an in-memory ring of the most recent TrailRingSize events, and the
// operational log, fanned out by one aggregate. It is the one composition
// every node composer -- the daemon, the desktop's embedded server -- opens,
// so their trails are the same thing. The file is opened, or created, here:
// a path that cannot be is returned as the file logger's error and nothing
// is opened. The file is confined to path's directory (NewFileLogger).
func OpenTrail(path string) (AuditLogger, error) {
	return OpenTrailIn(filepath.Dir(path), filepath.Base(path))
}

// OpenTrailIn is OpenTrail for the file name below dir, a node's data
// directory, confined to dir (NewFileLoggerIn): a symbolic link in the data
// directory -- at name, or at a directory on its path -- that resolves
// outside it refuses the trail rather than carrying it there.
func OpenTrailIn(dir, name string) (AuditLogger, error) {
	chain, err := NewFileLoggerIn(dir, name)
	if err != nil {
		return nil, err
	}
	return NewAggregateLogger(chain, NewRingBuffer(TrailRingSize), NewSlogSink()), nil
}
