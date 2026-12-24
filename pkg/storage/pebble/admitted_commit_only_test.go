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

package pebble

import (
	"sync/atomic"
	"testing"
	"time"
)

// Once the seal's gate closes, the barrier not yet sealed, a live admission
// covers only its own update's commit: the one batch opened through its
// views. Every other write through an admitted view -- a Set, a Delete, the
// commit of another batch, from the same view or another view of the
// admission -- is refused as a public write is, while the update's batch
// still commits in the drain, which waits for it (#1804, round 10 F5).
func TestPebbleStorage_AdmittedViewWritesOnlyItsUpdateCommitOnceTheGateCloses(t *testing.T) {
	var sealed atomic.Bool
	s, gate := gatedSealReadsStore(t, &sealed)
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := s.Admitted(adm)
	update := view.Batch()
	defer func() { _ = update.Close() }()
	if err := update.Set([]byte("k/update"), []byte("v")); err != nil {
		t.Fatalf("update batch Set: %v", err)
	}
	other := view.Batch()
	defer func() { _ = other.Close() }()
	if err := other.Set([]byte("k/other"), []byte("v")); err != nil {
		t.Fatalf("other batch Set: %v", err)
	}
	again := s.Admitted(adm).Batch()
	defer func() { _ = again.Close() }()
	if err := again.Set([]byte("k/again"), []byte("v")); err != nil {
		t.Fatalf("second view's batch Set: %v", err)
	}

	gate.Close()
	if err := gate.Drain(10 * time.Millisecond); err == nil {
		t.Fatal("the drain did not wait for the live admission")
	}

	wantSealed(t, "admitted Set with the gate closed", view.Set([]byte("k/set"), []byte("v")))
	wantSealed(t, "admitted Delete with the gate closed", view.Delete([]byte("k/1")))
	wantSealed(t, "another batch's Commit with the gate closed", other.Commit())
	wantSealed(t, "a second view's batch Commit with the gate closed", again.Commit())
	if err := update.Commit(); err != nil {
		t.Fatalf("the update's own commit with the gate closed: %v", err)
	}

	adm.Done()
	if err := gate.Drain(time.Second); err != nil {
		t.Fatalf("drain after the update finished: %v", err)
	}
	gate.Reopen()
	if v, err := s.Get([]byte("k/update")); err != nil || string(v) != "v" {
		t.Errorf("Get(k/update) = %q, %v; the update's commit did not land", v, err)
	}
	if v, err := s.Get([]byte("k/1")); err != nil || string(v) != "marker" {
		t.Errorf("Get(k/1) = %q, %v; the refused Delete landed", v, err)
	}
	for _, key := range []string{"k/set", "k/other", "k/again"} {
		if v, err := s.Get([]byte(key)); err != nil || v != nil {
			t.Errorf("Get(%s) = %q, %v; a refused write landed", key, v, err)
		}
	}
}

// An update whose batch is opened after the gate has closed (the gate closed
// between its admission and its apply) still commits in the drain: its first
// batch is the one its admission covers. A write through its view outside
// that batch is refused.
func TestPebbleStorage_AdmittedUpdateBatchOpenedAfterGateCloseCommits(t *testing.T) {
	var sealed atomic.Bool
	s, gate := gatedSealReadsStore(t, &sealed)
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := s.Admitted(adm)
	gate.Close()

	update := view.Batch()
	defer func() { _ = update.Close() }()
	if err := update.Set([]byte("k/update"), []byte("v")); err != nil {
		t.Fatalf("update batch Set: %v", err)
	}
	wantSealed(t, "admitted Set beside the update's batch", view.Set([]byte("k/set"), []byte("v")))
	if err := update.Commit(); err != nil {
		t.Fatalf("the update's own commit with the gate closed: %v", err)
	}
	adm.Done()
	gate.Reopen()
	if v, err := s.Get([]byte("k/update")); err != nil || string(v) != "v" {
		t.Errorf("Get(k/update) = %q, %v; the update's commit did not land", v, err)
	}
	if v, err := s.Get([]byte("k/set")); err != nil || v != nil {
		t.Errorf("Get(k/set) = %q, %v; the refused Set landed", v, err)
	}
}

// With the gate open, a write through an admitted view outside its update's
// batch is admitted as a public write is, and lands.
func TestPebbleStorage_AdmittedViewWritesWhileTheGateIsOpen(t *testing.T) {
	var sealed atomic.Bool
	s, _ := gatedSealReadsStore(t, &sealed)
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := s.Admitted(adm)
	update := view.Batch()
	defer func() { _ = update.Close() }()
	other := view.Batch()
	defer func() { _ = other.Close() }()
	if err := other.Set([]byte("k/other"), []byte("v")); err != nil {
		t.Fatalf("other batch Set: %v", err)
	}
	if err := view.Set([]byte("k/set"), []byte("v")); err != nil {
		t.Errorf("admitted Set with the gate open: %v", err)
	}
	if err := other.Commit(); err != nil {
		t.Errorf("another batch's Commit with the gate open: %v", err)
	}
	for _, key := range []string{"k/set", "k/other"} {
		if v, err := s.Get([]byte(key)); err != nil || string(v) != "v" {
			t.Errorf("Get(%s) = %q, %v; want the write", key, v, err)
		}
	}
}
