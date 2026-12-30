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

//go:build !integration

package store

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// ---------------------------------------------------------------------------
// factory.go: WithNoSync
// ---------------------------------------------------------------------------

// TestWithNoSync_ViaCreateFuncWith confirms that WithNoSync is applied when
// the state machine is constructed through NewMVCCCreateFuncWith.
func TestWithNoSync_ViaCreateFuncWith(t *testing.T) {
	cf := NewMVCCCreateFuncWith(nil, WithNoSync())
	if cf == nil {
		t.Fatal("expected non-nil CreateFunc")
	}
	dsm := cf(1, 1)
	if dsm == nil {
		t.Fatal("CreateFunc returned nil")
	}
	s, ok := dsm.(*MVCCStateMachine)
	if !ok {
		t.Fatalf("expected *MVCCStateMachine, got %T", dsm)
	}
	if !s.noSync {
		t.Fatal("expected noSync to be true after WithNoSync via factory")
	}
}

// TestWithNoSync_UpdateWorks confirms that a state machine with noSync=true
// still accepts and applies commands correctly.
func TestWithNoSync_UpdateWorks(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := NewMVCCStateMachine(nil)
	s.noSync = true
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	entries := []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("ns-key"), []byte("ns-val"), 0))},
	}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update with noSync: %v", err)
	}
	if results[0].Value == 0 {
		t.Fatal("expected non-zero revision from put with noSync")
	}
}

// ---------------------------------------------------------------------------
// factory.go: NewPebbleCreateFuncWith
// ---------------------------------------------------------------------------

// TestNewPebbleCreateFuncWith_WithConfigurators verifies that PebbleConfigurator
// functions are applied to the state machine after construction.
func TestNewPebbleCreateFuncWith_WithConfigurators(t *testing.T) {
	lr := lease.NewLessor()
	defer lr.Close()

	hub := watch.NewHub()
	defer hub.Close()

	cf := NewPebbleCreateFuncWith(
		nil,
		func(s *PebbleStateMachine) { s.SetLessor(lr) },
		func(s *PebbleStateMachine) { s.SetWatchHub(hub) },
		func(s *PebbleStateMachine) { s.SetTimeSeriesEnabled(true) },
	)

	dsm := cf(1, 1)
	if dsm == nil {
		t.Fatal("CreateFunc returned nil")
	}
	s, ok := dsm.(*PebbleStateMachine)
	if !ok {
		t.Fatalf("expected *PebbleStateMachine, got %T", dsm)
	}
	if s.Lessor() != lr {
		t.Fatal("expected lessor to be set via PebbleConfigurator")
	}
	if s.hub != hub {
		t.Fatal("expected hub to be set via PebbleConfigurator")
	}
	if !s.enableTimeSeries {
		t.Fatal("expected enableTimeSeries to be true via PebbleConfigurator")
	}
}

// TestNewPebbleCreateFuncWith_CanOpenAndOperate confirms a PebbleStateMachine
// constructed via the factory can be opened and operated.
func TestNewPebbleCreateFuncWith_CanOpenAndOperate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")

	cf := NewPebbleCreateFuncWith(nil)
	dsm := cf(1, 1)
	s := dsm.(*PebbleStateMachine)

	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if idx != 0 {
		t.Fatalf("expected 0 for fresh DB, got %d", idx)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	cmd, err := kv.EncodePut([]byte("pebble-factory-key"), []byte("pebble-factory-val"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	val, err := s.Lookup(context.Background(), []byte("pebble-factory-key"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("pebble-factory-val")) {
		t.Fatalf("expected pebble-factory-val, got %s", val)
	}
}

// ---------------------------------------------------------------------------
// factory.go: MVCCOption functional options
// ---------------------------------------------------------------------------

func TestWithLessor_AppliesLessor(t *testing.T) {
	lr := lease.NewLessor()
	defer lr.Close()

	cf := NewMVCCCreateFuncWith(nil, WithLessor(lr))
	if cf == nil {
		t.Fatal("expected non-nil CreateFunc")
	}
	dsm := cf(1, 1)
	if dsm == nil {
		t.Fatal("CreateFunc returned nil")
	}
	machine, ok := dsm.(*MVCCStateMachine)
	if !ok {
		t.Fatalf("CreateFunc built %T, want *MVCCStateMachine", dsm)
	}
	if machine.Lessor() != lr {
		t.Fatal("the lessor was not attached")
	}
}

// TestWithLogs_AttachesRegistry proves the option hands a log registry to
// every state machine the create function builds, and a different one to
// each: a chain shared by two groups would let one group's restore overwrite
// the other's heads.
func TestWithLogs_AttachesRegistry(t *testing.T) {
	cf := NewMVCCCreateFuncWith(nil, WithLogs())
	if cf == nil {
		t.Fatal("expected non-nil CreateFunc")
	}
	seen := make(map[*vlog.Chain]uint64)
	for _, replica := range []uint64{1, 2} {
		machine, ok := cf(1, replica).(*MVCCStateMachine)
		if !ok {
			t.Fatalf("replica %d: CreateFunc did not build an MVCCStateMachine", replica)
		}
		if machine.logs == nil {
			t.Fatalf("replica %d: the log registry was not attached", replica)
		}
		if other, dup := seen[machine.logs]; dup {
			t.Fatalf("replicas %d and %d share one log registry", other, replica)
		}
		seen[machine.logs] = replica
	}
}

func TestWithWatchHub_AppliesHub(t *testing.T) {
	hub := watch.NewHub()
	defer hub.Close()

	cf := NewMVCCCreateFuncWith(nil, WithWatchHub(hub))
	if cf == nil {
		t.Fatal("expected non-nil CreateFunc")
	}
	dsm := cf(1, 1)
	if dsm == nil {
		t.Fatal("CreateFunc returned nil")
	}
	machine, ok := dsm.(*MVCCStateMachine)
	if !ok {
		t.Fatalf("CreateFunc built %T, want *MVCCStateMachine", dsm)
	}
	if machine.hub != hub {
		t.Fatal("the watch hub was not attached")
	}
}

func TestWithTimeSeriesEnabled_SetsFlag(t *testing.T) {
	cf := NewMVCCCreateFuncWith(nil, WithTimeSeriesEnabled())
	if cf == nil {
		t.Fatal("expected non-nil CreateFunc")
	}
	dsm := cf(1, 1)
	if dsm == nil {
		t.Fatal("CreateFunc returned nil")
	}
	machine, ok := dsm.(*MVCCStateMachine)
	if !ok {
		t.Fatalf("CreateFunc built %T, want *MVCCStateMachine", dsm)
	}
	if !machine.enableTimeSeries {
		t.Fatal("time-series storage was not enabled")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine configuration methods
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_SetLessor_AppliesLessor(t *testing.T) {
	lr := lease.NewLessor()
	defer lr.Close()

	s := NewPebbleStateMachine(nil)
	s.SetLessor(lr)
	if s.Lessor() != lr {
		t.Fatal("expected lessor to be set")
	}
}

func TestPebbleStateMachine_SetWatchHub_AppliesHub(t *testing.T) {
	hub := watch.NewHub()
	defer hub.Close()

	s := NewPebbleStateMachine(nil)
	s.SetWatchHub(hub)
	if s.hub != hub {
		t.Fatal("expected hub to be set")
	}
}

func TestPebbleStateMachine_SetTimeSeriesEnabled_SetsFlag(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	s.SetTimeSeriesEnabled(true)
	if !s.enableTimeSeries {
		t.Fatal("expected enableTimeSeries to be true")
	}
}

// ---------------------------------------------------------------------------
// factory.go: NewMVCCCreateFuncWith with pebble options
// ---------------------------------------------------------------------------

func TestNewMVCCCreateFuncWith_WithPebbleOpts(t *testing.T) {
	cf := NewMVCCCreateFuncWith(
		[]Option{WithMaxOpenFiles(100)},
		WithTimeSeriesEnabled(),
	)
	if cf == nil {
		t.Fatal("expected non-nil CreateFunc")
	}
	dsm := cf(1, 1)
	if dsm == nil {
		t.Fatal("CreateFunc returned nil")
	}
	machine, ok := dsm.(*MVCCStateMachine)
	if !ok {
		t.Fatalf("CreateFunc built %T, want *MVCCStateMachine", dsm)
	}
	if machine.opts.MaxOpenFiles != 100 {
		t.Fatalf("MaxOpenFiles = %d, want 100", machine.opts.MaxOpenFiles)
	}
	if !machine.enableTimeSeries {
		t.Fatal("time-series storage was not enabled")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: direct construction with options
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_DirectConstruction_WithOptions(t *testing.T) {
	s := NewPebbleStateMachine(&pebble.Options{MaxOpenFiles: 100})
	s.SetTimeSeriesEnabled(true)
	if s == nil {
		t.Fatal("expected non-nil PebbleStateMachine")
	}
	if !s.enableTimeSeries {
		t.Fatal("expected enableTimeSeries to be true")
	}
	if s.opts.MaxOpenFiles != 100 {
		t.Fatalf("MaxOpenFiles = %d, want 100", s.opts.MaxOpenFiles)
	}
}

// ---------------------------------------------------------------------------
// Factory: WithCacheSize and WithWALDir
// ---------------------------------------------------------------------------

func TestWithCacheSize_Option(t *testing.T) {
	cf := NewMVCCCreateFunc(WithCacheSize(16 * 1024 * 1024))
	if cf == nil {
		t.Fatal("expected non-nil CreateFunc")
	}
	dsm := cf(1, 1)
	if dsm == nil {
		t.Fatal("CreateFunc returned nil")
	}
	machine, ok := dsm.(*MVCCStateMachine)
	if !ok {
		t.Fatalf("CreateFunc built %T, want *MVCCStateMachine", dsm)
	}
	if machine.opts.Cache == nil || machine.opts.Cache.MaxSize() != 16*1024*1024 {
		t.Fatal("the block cache does not have the configured size")
	}
}

func TestWithWALDir_Option(t *testing.T) {
	walDir := t.TempDir()
	cf := NewMVCCCreateFunc(WithWALDir(walDir))
	if cf == nil {
		t.Fatal("expected non-nil CreateFunc")
	}
	dsm := cf(1, 1)
	if dsm == nil {
		t.Fatal("CreateFunc returned nil")
	}
	machine, ok := dsm.(*MVCCStateMachine)
	if !ok {
		t.Fatalf("CreateFunc built %T, want *MVCCStateMachine", dsm)
	}
	if machine.opts.WALDir != walDir {
		t.Fatalf("WALDir = %q, want %q", machine.opts.WALDir, walDir)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Accessor methods
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_SetWatchHub(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	defer hub.Close()

	// Hub should be set (no public accessor, but exercise the path).
	if s.hub != hub {
		t.Fatal("expected hub to be set")
	}
}

func TestMVCCStateMachine_SetLessor(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	defer lr.Close()

	if s.Lessor() != lr {
		t.Fatal("expected lessor to be set")
	}
}

// ---------------------------------------------------------------------------
// factory.go: WithWALDir option
// ---------------------------------------------------------------------------

func TestWithWALDir_SetsWALDir(t *testing.T) {
	walDir := t.TempDir()
	opt := WithWALDir(walDir)
	pOpts := &pebble.Options{}
	opt(pOpts)
	if pOpts.WALDir != walDir {
		t.Fatalf("expected WALDir %q, got %q", walDir, pOpts.WALDir)
	}
}
