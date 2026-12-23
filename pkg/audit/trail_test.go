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
	"context"
	"os"
	"path/filepath"
	"testing"
)

// OpenTrail composes the file, the ring and the operational log: a record
// is durable in the file and answerable from the trail.
func TestOpenTrail_RecordsDurablyAndAnswersQueries(t *testing.T) {
	path := filepath.Join(t.TempDir(), DefaultTrailFile)
	trail, err := OpenTrail(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := trail.Emit(ctx, AuditEvent{Actor: "a", Resource: "r", Action: "x", Outcome: OutcomeSuccess}); err != nil {
		t.Fatal(err)
	}
	page, err := trail.Query(ctx, Filter{Action: "x"})
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("query = %+v, %v", page, err)
	}
	if err := trail.Close(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || info.Size() == 0 {
		t.Fatalf("the trail file holds nothing: %v", err)
	}
}

// A path that cannot be opened opens nothing.
func TestOpenTrail_UnopenablePath(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, DefaultTrailFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if trail, err := OpenTrail(filepath.Join(dir, DefaultTrailFile)); err == nil || trail != nil {
		t.Fatalf("OpenTrail over a directory = %v, %v", trail, err)
	}
}
