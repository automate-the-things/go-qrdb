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
)

// An admitted view writes under its admission only while the episode it was
// admitted in has not begun: once a sealed episode begins under the
// admission, its writes are refused with the episode's cause, even after a
// resume ends the episode. A fresh admission in the new episode, and the
// public store, write again (#1804).
func TestDurably_AdmittedViewRefusesWriteOutsideEpisode(t *testing.T) {
	s := sealReadsStore(t, new(atomic.Bool))
	s.seals.isSealed = func(error) bool { return true }
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := s.Admitted(adm)
	if err := view.Set([]byte("k/2"), []byte("v")); err != nil {
		t.Fatalf("admitted Set in its episode: %v", err)
	}
	staged := view.Batch()
	defer func() { _ = staged.Close() }()
	if err := staged.Set([]byte("k/4"), []byte("v")); err != nil {
		t.Fatalf("batch Set: %v", err)
	}

	cause := errors.New("sealed background error")
	s.seals.observe(cause)
	s.seals.resume()
	if err := s.seals.Err(); err != nil {
		t.Fatalf("Err() after resume = %v; want nil", err)
	}

	var sealed *SealedError
	err = view.Set([]byte("k/3"), []byte("v"))
	if !errors.As(err, &sealed) || !errors.Is(err, cause) {
		t.Errorf("admitted Set after a seal under its admission = %v; want the episode's *SealedError", err)
	}
	if err := view.Delete([]byte("k/1")); !errors.Is(err, cause) {
		t.Errorf("admitted Delete after a seal under its admission = %v; want the episode's cause", err)
	}
	if err := staged.Commit(); !errors.Is(err, cause) {
		t.Errorf("admitted batch Commit after a seal under its admission = %v; want the episode's cause", err)
	}
	for _, key := range []string{"k/3", "k/4"} {
		if v, err := s.Get([]byte(key)); err != nil || v != nil {
			t.Errorf("Get(%s) = %q, %v; the refused write landed", key, v, err)
		}
	}

	// A fresh admission is in the new episode; the public store writes too.
	fresh, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit after resume: %v", err)
	}
	defer fresh.Done()
	if err := s.Admitted(fresh).Set([]byte("k/5"), []byte("v")); err != nil {
		t.Errorf("Set under a fresh admission after resume: %v", err)
	}
	if err := s.Set([]byte("k/6"), []byte("v")); err != nil {
		t.Errorf("public Set after resume: %v", err)
	}
	if ok, err := s.CompareAndSwap(context.Background(), []byte("k/6"), []byte("v"), []byte("w")); !ok || err != nil {
		t.Errorf("public CompareAndSwap after resume = %v, %v; want swapped", ok, err)
	}
}
