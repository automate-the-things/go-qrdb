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
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// wantSealed fails the test unless err is the barrier's *SealedError.
func wantSealed(t *testing.T, what string, err error) {
	t.Helper()
	var sealedErr *SealedError
	if !errors.As(err, &sealedErr) || !errors.Is(err, ErrBarrierSealed) {
		t.Errorf("%s: err = %v, want the barrier's *SealedError", what, err)
	}
}

// wantIteratorSealed fails the test unless every move of it is refused and
// its Error reports the barrier's *SealedError.
func wantIteratorSealed(t *testing.T, what string, it storage.Iterator) {
	t.Helper()
	if it.SeekToFirst() || it.SeekToLast() || it.Seek([]byte("k/")) || it.Next() || it.Prev() || it.Valid() {
		t.Errorf("%s: a sealed iterator moved to a valid position", what)
	}
	if k, v := it.Key(), it.Value(); k != nil || v != nil {
		t.Errorf("%s: a sealed iterator served key %q value %q", what, k, v)
	}
	wantSealed(t, what+" Error", it.Error())
}

func TestPebbleStorage_SealedBarrierRefusesBatchReads(t *testing.T) {
	var sealed atomic.Bool
	s := sealReadsStore(t, &sealed)
	b := s.Batch()
	defer func() { _ = b.Close() }()

	if v, err := b.Get([]byte("k/1")); err != nil || string(v) != "marker" {
		t.Fatalf("unsealed batch Get = %q, %v; want the marker", v, err)
	}
	open := b.NewIterator(nil)
	defer func() { _ = open.Close() }()
	if !open.SeekToFirst() {
		t.Fatalf("unsealed batch iterator: %v", open.Error())
	}

	sealed.Store(true)
	v, err := b.Get([]byte("k/1"))
	if v != nil {
		t.Errorf("sealed batch Get served %q", v)
	}
	wantSealed(t, "sealed batch Get", err)
	it := b.NewIterator(nil)
	wantIteratorSealed(t, "sealed batch NewIterator", it)
	_ = it.Close()
	wantIteratorSealed(t, "batch iterator opened before the seal", open)
}

func TestPebbleStorage_SnapshotTakenBeforeTheSealRefusesReads(t *testing.T) {
	var sealed atomic.Bool
	s := sealReadsStore(t, &sealed)
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()
	open := snap.NewIterator(nil)
	defer func() { _ = open.Close() }()
	if !open.SeekToFirst() {
		t.Fatalf("unsealed snapshot iterator: %v", open.Error())
	}

	sealed.Store(true)
	v, err := snap.Get([]byte("k/1"))
	if v != nil {
		t.Errorf("sealed snapshot Get served %q", v)
	}
	wantSealed(t, "sealed snapshot Get", err)
	it := snap.NewIterator(nil)
	wantIteratorSealed(t, "sealed snapshot NewIterator", it)
	_ = it.Close()
	wantIteratorSealed(t, "snapshot iterator opened before the seal", open)
}

func TestPebbleStorage_IteratorOpenedBeforeTheSealRefusesReads(t *testing.T) {
	var sealed atomic.Bool
	s := sealReadsStore(t, &sealed)
	it := s.NewIterator(nil)
	defer func() { _ = it.Close() }()
	if !it.SeekToFirst() || string(it.Value()) != "marker" {
		t.Fatalf("unsealed iterator: %v", it.Error())
	}

	sealed.Store(true)
	wantIteratorSealed(t, "iterator opened before the seal", it)

	// The refusal is kept: an iterator that met the seal stays invalid.
	sealed.Store(false)
	if it.SeekToFirst() {
		t.Error("an iterator that met the seal served again after the unseal")
	}
	wantSealed(t, "iterator after the unseal", it.Error())
}

func TestPebbleStorage_SealedCompareAndSwapRevealsNothing(t *testing.T) {
	var sealed atomic.Bool
	s := sealReadsStore(t, &sealed)
	sealed.Store(true)
	ctx := context.Background()
	for _, expected := range []string{"marker", "other"} {
		swapped, err := s.CompareAndSwap(ctx, []byte("k/1"), []byte(expected), []byte("next"))
		if swapped {
			t.Errorf("sealed CAS(expected %q) swapped", expected)
		}
		wantSealed(t, "sealed CAS(expected "+expected+")", err)
	}
	swapped, err := s.CompareAndSwap(ctx, []byte("k/absent"), []byte("x"), []byte("next"))
	if swapped {
		t.Error("sealed CAS on an absent key swapped")
	}
	wantSealed(t, "sealed CAS on an absent key", err)
}

func TestPebbleStorage_ReadsRefusedFromTheMomentTheGateCloses(t *testing.T) {
	var sealed atomic.Bool
	s := sealReadsStore(t, &sealed)
	var gate quiesce.Gate
	s.seals.gate = &gate
	s.seals.lease = gate.Register("reads")
	open := s.NewIterator(nil)
	defer func() { _ = open.Close() }()
	if !open.SeekToFirst() {
		t.Fatalf("iterator before the drain: %v", open.Error())
	}

	// Work admitted before the close finishes its own reads in the drain,
	// through its own view; the public reads are refused at once.
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	view := s.Admitted(adm)
	gate.Close()
	for op, err := range readEntryPoints(t, view) {
		if err != nil {
			t.Errorf("admitted %s with the gate closed: %v", op, err)
		}
	}
	for op, err := range readEntryPoints(t, s) {
		wantSealed(t, "public "+op+" while admitted work drains", err)
	}
	adm.Done()
	if _, err := view.Get([]byte("k/1")); !errors.Is(err, ErrBarrierSealed) {
		t.Errorf("the admitted view's Get after Done = %v; want the public refusal", err)
	}

	// The seal's drain with no admitted work left: the gate is closed, the
	// barrier not yet sealed.
	for op, err := range readEntryPoints(t, s) {
		wantSealed(t, "during the drain "+op, err)
	}
	if snap, err := s.Snapshot(); err == nil {
		_ = snap.Close()
		t.Error("a public Snapshot was taken during the drain")
	} else {
		wantSealed(t, "during the drain Snapshot", err)
	}
	_, err = s.Batch().Get([]byte("k/1"))
	wantSealed(t, "during the drain batch Get", err)
	wantIteratorSealed(t, "iterator during the drain", open)
	if err := s.Set([]byte("k/2"), []byte("v")); err == nil {
		t.Error("a write was admitted during the drain")
	}

	gate.Reopen()
	for op, err := range readEntryPoints(t, s) {
		if err != nil {
			t.Errorf("after the gate reopens %s: %v", op, err)
		}
	}
}

// The admitted view's batches, snapshots and iterators serve the admitted
// work in the drain, and every one of them is refused once the barrier is
// sealed, the admission still held (#1804).
func TestPebbleStorage_AdmittedViewDerivedReadsServeTheDrainAndRefuseOnceSealed(t *testing.T) {
	var sealed atomic.Bool
	s := sealReadsStore(t, &sealed)
	var gate quiesce.Gate
	s.seals.gate = &gate
	s.seals.lease = gate.Register("reads")
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := s.Admitted(adm)
	gate.Close()

	b := view.Batch()
	defer func() { _ = b.Close() }()
	if v, err := b.Get([]byte("k/1")); err != nil || string(v) != "marker" {
		t.Fatalf("admitted batch Get in the drain = %q, %v; want the marker", v, err)
	}
	bit := b.NewIterator(nil)
	defer func() { _ = bit.Close() }()
	if !bit.SeekToFirst() || string(bit.Value()) != "marker" {
		t.Fatalf("admitted batch iterator in the drain: %v", bit.Error())
	}
	snap, err := view.Snapshot()
	if err != nil {
		t.Fatalf("admitted Snapshot in the drain: %v", err)
	}
	defer func() { _ = snap.Close() }()
	if v, err := snap.Get([]byte("k/1")); err != nil || string(v) != "marker" {
		t.Fatalf("admitted snapshot Get in the drain = %q, %v; want the marker", v, err)
	}
	sit := snap.NewIterator(nil)
	defer func() { _ = sit.Close() }()
	if !sit.SeekToFirst() || string(sit.Value()) != "marker" {
		t.Fatalf("admitted snapshot iterator in the drain: %v", sit.Error())
	}
	it := view.NewIterator(nil)
	defer func() { _ = it.Close() }()
	if !it.SeekToFirst() || string(it.Value()) != "marker" {
		t.Fatalf("admitted iterator in the drain: %v", it.Error())
	}

	sealed.Store(true)
	for op, err := range readEntryPoints(t, view) {
		wantSealed(t, "admitted "+op+" under a sealed barrier", err)
	}
	v, err := b.Get([]byte("k/1"))
	if v != nil {
		t.Errorf("admitted batch Get under a sealed barrier served %q", v)
	}
	wantSealed(t, "admitted batch Get under a sealed barrier", err)
	v, err = snap.Get([]byte("k/1"))
	if v != nil {
		t.Errorf("admitted snapshot Get under a sealed barrier served %q", v)
	}
	wantSealed(t, "admitted snapshot Get under a sealed barrier", err)
	wantIteratorSealed(t, "admitted batch iterator under a sealed barrier", bit)
	wantIteratorSealed(t, "admitted snapshot iterator under a sealed barrier", sit)
	wantIteratorSealed(t, "admitted iterator under a sealed barrier", it)
}

// An admission admits reads only of the store whose watch issued it: a view
// of store B built over an admission of store A is B itself, so its reads
// are refused once B's gate closes (B's drain does not wait for A's lease),
// before and after A's admission is done.
func TestPebbleStorage_AdmissionOfAnotherStoreAdmitsNothing(t *testing.T) {
	var sealedA, sealedB atomic.Bool
	a := sealReadsStore(t, &sealedA)
	b := sealReadsStore(t, &sealedB)
	var gateA, gateB quiesce.Gate
	a.seals.gate = &gateA
	a.seals.lease = gateA.Register("reads")
	b.seals.gate = &gateB
	b.seals.lease = gateB.Register("reads")
	admA, err := a.seals.Admit()
	if err != nil {
		t.Fatalf("Admit on A: %v", err)
	}
	view := b.Admitted(admA)
	if view != b {
		t.Error("B.Admitted(an admission of A) built an admitted view; want B")
	}
	gateB.Close()
	for op, err := range readEntryPoints(t, view) {
		wantSealed(t, "B's "+op+" under A's admission with B's gate closed", err)
	}
	admA.Done()
	for op, err := range readEntryPoints(t, view) {
		wantSealed(t, "B's "+op+" after A's admission is done", err)
	}

	// readable is bound to the issuing watch even for a view built by hand.
	forged := &PebbleStorage{pebbleCore: b.pebbleCore, adm: newAdmission(a.seals)}
	if _, err := forged.Get([]byte("k/1")); !errors.Is(err, ErrBarrierSealed) {
		t.Errorf("a view of B holding A's admission Get = %v; want B's refusal", err)
	}
}

// A snapshot taken through the public store and then admitted reads the same
// Pebble snapshot through the admission: its reads serve the drain after the
// gate closes and refuse once the barrier seals, while the original snapshot
// is refused from the close. Closing the view leaves the original open;
// closing the original closes the view's reads.
func TestPebbleSnapshot_AdmittedViewServesTheDrainAndRefusesOnceSealed(t *testing.T) {
	var sealed atomic.Bool
	s := sealReadsStore(t, &sealed)
	var gate quiesce.Gate
	s.seals.gate = &gate
	s.seals.lease = gate.Register("reads")
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := snap.(*pebbleSnapshot).Admitted(adm)
	// A write after the snapshot is not in the view's point-in-time contents.
	if err := s.Set([]byte("k/2"), []byte("later")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	gate.Close()

	if v, err := view.Get([]byte("k/1")); err != nil || string(v) != "marker" {
		t.Fatalf("admitted snapshot Get in the drain = %q, %v; want the marker", v, err)
	}
	if v, err := view.Get([]byte("k/2")); err != nil || v != nil {
		t.Fatalf("admitted snapshot Get of a later write = %q, %v; want not found", v, err)
	}
	it := view.NewIterator(nil)
	if !it.SeekToFirst() || string(it.Value()) != "marker" {
		t.Fatalf("admitted snapshot iterator in the drain: %v", it.Error())
	}
	_ = it.Close()
	v, err := snap.Get([]byte("k/1"))
	if v != nil {
		t.Errorf("the public snapshot served %q in the drain", v)
	}
	wantSealed(t, "public snapshot Get in the drain", err)
	wantIteratorSealed(t, "public snapshot iterator in the drain", snap.NewIterator(nil))

	sealed.Store(true)
	v, err = view.Get([]byte("k/1"))
	if v != nil {
		t.Errorf("admitted snapshot Get under a sealed barrier served %q", v)
	}
	wantSealed(t, "admitted snapshot Get under a sealed barrier", err)
	wantIteratorSealed(t, "admitted snapshot iterator under a sealed barrier", view.NewIterator(nil))

	// The view does not own the Pebble snapshot.
	sealed.Store(false)
	gate.Reopen()
	if err := view.Close(); err != nil {
		t.Fatalf("view Close: %v", err)
	}
	if v, err := snap.Get([]byte("k/1")); err != nil || string(v) != "marker" {
		t.Fatalf("snapshot Get after its view closed = %q, %v; want the marker", v, err)
	}
	view2 := snap.(*pebbleSnapshot).Admitted(nil)
	if err := snap.Close(); err != nil {
		t.Fatalf("snapshot Close: %v", err)
	}
	var closed *storage.ClosedError
	if _, err := view2.Get([]byte("k/1")); !errors.As(err, &closed) {
		t.Errorf("view Get after its snapshot closed = %v; want the closed error", err)
	}
	if it := view2.NewIterator(nil); it.Valid() || it.SeekToFirst() {
		t.Error("view iterator after its snapshot closed is not closed")
	}
}

// A view of a view shares the owner's Pebble snapshot: closing the owner, or
// any view between, refuses reads through every view below it.
func TestPebbleSnapshot_AdmittedViewOfAViewRefusesOnceAnAncestorCloses(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(owner, view1 storage.Snapshot) error
	}{
		{"owner closed", func(owner, _ storage.Snapshot) error { return owner.Close() }},
		{"intermediate view closed", func(_, view1 storage.Snapshot) error { return view1.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sealed atomic.Bool
			s := sealReadsStore(t, &sealed)
			owner, err := s.Snapshot()
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			defer func() { _ = owner.Close() }()
			adm, err := s.seals.Admit()
			if err != nil {
				t.Fatalf("Admit: %v", err)
			}
			defer adm.Done()
			view1 := owner.(*pebbleSnapshot).Admitted(adm)
			view2 := view1.(*pebbleSnapshot).Admitted(adm)
			if v, err := view2.Get([]byte("k/1")); err != nil || string(v) != "marker" {
				t.Fatalf("view of a view Get = %q, %v; want the marker", v, err)
			}
			if err := tc.close(owner, view1); err != nil {
				t.Fatalf("Close: %v", err)
			}
			var closed *storage.ClosedError
			if v, err := view2.Get([]byte("k/1")); !errors.As(err, &closed) {
				t.Errorf("view of a view Get after an ancestor closed = %q, %v; want the closed error", v, err)
			}
			it := view2.NewIterator(nil)
			if it.Valid() || it.SeekToFirst() {
				t.Error("view of a view iterator after an ancestor closed is not closed")
			}
			_ = it.Close()
		})
	}
}

// gateOnlyFS is a filesystem over a barrier with a quiesce gate that cannot
// report whether the barrier is sealed.
type gateOnlyFS struct {
	vfs.FS
	gate *quiesce.Gate
}

func (fs gateOnlyFS) Quiesce() *quiesce.Gate { return fs.gate }

func TestSealWatch_UnreadableBarrierStateFailsClosed(t *testing.T) {
	w := NewSealWatch(&recordingLogger{}, nil)
	w.Attach(&pebble.Options{FS: gateOnlyFS{FS: vfs.NewMem(), gate: &quiesce.Gate{}}})
	wantSealed(t, "Readable over a barrier that cannot say", w.Readable())
	wantSealed(t, "Check over a barrier that cannot say", w.Check())

	plain := NewSealWatch(&recordingLogger{}, nil)
	plain.Attach(&pebble.Options{FS: vfs.NewMem()})
	if err := plain.Readable(); err != nil {
		t.Errorf("Readable with no barrier = %v, want nil", err)
	}
}

func TestSealWatch_ReadCheckTakesNoLock(t *testing.T) {
	w := NewSealWatch(&recordingLogger{}, func(error) bool { return true })
	w.observe(errors.New("sealed"))
	w.mu.Lock()
	defer w.mu.Unlock()
	done := make(chan error, 2)
	go func() { done <- w.Readable() }()
	go func() { done <- w.Err() }()
	for range 2 {
		select {
		case err := <-done:
			var sealedErr *SealedError
			if !errors.As(err, &sealedErr) {
				t.Errorf("read check = %v, want the episode's *SealedError", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the read check waited on the seal watch's mutex")
		}
	}
}

func TestSealedError_MessageHasOnePrefix(t *testing.T) {
	err := &SealedError{Err: ErrBarrierSealed}
	if got, want := err.Error(), ErrBarrierSealed.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}
