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

package store

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// sealableBarrierFS is a gated filesystem whose barrier a test seals.
type sealableBarrierFS struct {
	vfs.FS
	gate   *quiesce.Gate
	sealed atomic.Bool
}

func (fs *sealableBarrierFS) Quiesce() *quiesce.Gate { return fs.gate }
func (fs *sealableBarrierFS) BarrierSealed() bool    { return fs.sealed.Load() }

// TestPebbleStateMachine_KeyLookupsReadThroughTheAdmission checks the byte,
// string and staged-key lookups read through the lookup's admitted reader,
// not the raw database: a barrier that seals after the lookup was admitted
// refuses the read rather than serving its value (finding 5, #1868).
func TestPebbleStateMachine_KeyLookupsReadThroughTheAdmission(t *testing.T) {
	queries := []struct {
		name  string
		query interface{}
	}{
		{"[]byte", []byte("k")},
		{"string", "k"},
		{"service.ImportStageMetaQuery", service.ImportStageMetaQuery{SessionID: "s"}},
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			var gate quiesce.Gate
			fs := &sealableBarrierFS{FS: vfs.NewMem(), gate: &gate}
			s := NewPebbleStateMachine(&pebble.Options{FS: fs})
			if _, err := s.Open(context.Background(), "sm", nil); err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()
			cmd, err := protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if _, err := s.Lookup(context.Background(), q.query); err != nil {
				var nf *kv.KeyNotFoundError
				if !errors.As(err, &nf) {
					t.Fatalf("Lookup before the seal = %v", err)
				}
			}

			lookupAdmittedHook = func() { fs.sealed.Store(true) }
			defer func() { lookupAdmittedHook = nil }()
			var sealed *pebbleStorage.SealedError
			if res, err := s.Lookup(context.Background(), q.query); !errors.As(err, &sealed) {
				t.Fatalf("Lookup across the seal = %v, %v; want a *SealedError", res, err)
			}
		})
	}
}

// TestPebbleStateMachine_ReaderBuiltOnceByOpen checks Open builds the one
// reader every admitted read takes its view of, the lookups and restores
// reuse it rather than wrapping the database per read, and Close clears
// it (finding 16, #1868).
func TestPebbleStateMachine_ReaderBuiltOnceByOpen(t *testing.T) {
	s := NewPebbleStateMachine(&pebble.Options{FS: vfs.NewMem()})
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	built := s.reader
	if built == nil {
		t.Fatal("Open left no reader")
	}
	for i := 0; i < 3; i++ {
		if _, err := s.Lookup(context.Background(), "k"); err == nil {
			t.Fatal("Lookup of an unwritten key = nil error")
		}
		if _, err := s.BytesLookup([]byte("k")); err == nil {
			t.Fatal("BytesLookup of an unwritten key = nil error")
		}
		if s.reader != built {
			t.Fatal("a lookup replaced the reader Open built")
		}
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if s.reader != nil {
		t.Fatal("Close left the reader of the closed database")
	}
}
