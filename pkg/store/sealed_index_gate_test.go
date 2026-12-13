// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// openIndexedSealable opens a PebbleStateMachine over a barrier the test
// seals, with index "by_team" on field team and one entity indexed under
// "red".
func openIndexedSealable(t *testing.T) (*PebbleStateMachine, *sealableBarrierFS) {
	t.Helper()
	var gate quiesce.Gate
	fs := &sealableBarrierFS{FS: vfs.NewMem(), gate: &gate}
	s := NewPebbleStateMachine(&pebble.Options{FS: fs})
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	create, err := protocol.EncodeIndexCreateOpts("by_team", "team", protocol.IndexCreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: create}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := s.indexes["by_team"].Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("index Put before the seal: %v", err)
	}
	if keys, err := s.indexes["by_team"].Get([]byte("red")); err != nil || len(keys) != 1 {
		t.Fatalf("index Get before the seal = %q, %v; want member/1", keys, err)
	}
	return s, fs
}

func wantSealedErr(t *testing.T, what string, err error) {
	t.Helper()
	var sealed *pebbleStorage.SealedError
	if !errors.As(err, &sealed) {
		t.Errorf("%s on a sealed barrier = %v; want a *SealedError", what, err)
	}
}

// TestPebbleStateMachine_SealedBarrierGatesIndexDirectly checks the index a
// store creates is gated on the store's seal watch itself: called directly,
// past every store entry point, each of its key-touching methods refuses a
// sealed barrier with a *SealedError rather than reading or writing the raw
// database (#1821).
func TestPebbleStateMachine_SealedBarrierGatesIndexDirectly(t *testing.T) {
	s, fs := openIndexedSealable(t)
	idx := s.indexes["by_team"]
	fs.sealed.Store(true)

	keys, err := idx.Get([]byte("red"))
	wantSealedErr(t, "index Get", err)
	if len(keys) != 0 {
		t.Errorf("index Get on a sealed barrier answered %q", keys)
	}
	_, err = idx.Scan(nil, nil)
	wantSealedErr(t, "index Scan", err)
	_, err = idx.GetAll()
	wantSealedErr(t, "index GetAll", err)
	wantSealedErr(t, "index Put", idx.Put([]byte("member/2"), []byte("blue")))
	wantSealedErr(t, "index Delete", idx.Delete([]byte("member/1"), []byte("red")))
	wantSealedErr(t, "index Clear", idx.Clear())

	// Unsealed again, the refused writes changed nothing.
	fs.sealed.Store(false)
	all, err := idx.GetAll()
	if err != nil || len(all) != 1 || string(all[0]) != "member/1" {
		t.Errorf("index after the refused writes = %q, %v; want only member/1", all, err)
	}
}

// TestPebbleStateMachine_IndexCreateRefusesBarrierSealedAfterAdmission
// checks an index create whose Update was admitted before the barrier sealed
// refuses at its own seal admission, before it closes, clears or backfills
// anything: a fresh index is not installed, and a re-create of an existing
// index at another value type leaves the existing index open and intact.
// Update itself refuses a barrier sealed before admission, so the seal lands
// after it (#1821).
func TestPebbleStateMachine_IndexCreateRefusesBarrierSealedAfterAdmission(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts protocol.IndexCreateOptions
	}{
		{"fresh", protocol.IndexCreateOptions{}},
		{"by_team", protocol.IndexCreateOptions{Numeric: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, fs := openIndexedSealable(t)
			existing := s.indexes["by_team"]
			create, err := protocol.EncodeIndexCreateOpts(tc.name, "team", tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			updateAdmittedHook = func() { fs.sealed.Store(true) }
			defer func() { updateAdmittedHook = nil }()
			err = s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: create}}, make([]sm.Result, 1))
			wantSealedErr(t, "Update index create admitted before the seal", err)

			updateAdmittedHook = nil
			fs.sealed.Store(false)
			if tc.name == "fresh" {
				if _, ok := s.indexes[tc.name]; ok {
					t.Errorf("refused create installed index %q", tc.name)
				}
				return
			}
			if s.indexes["by_team"] != existing || s.indexValueTypes["by_team"] == index.IndexValueTypeNumeric {
				t.Errorf("refused re-create replaced index by_team")
			}
			if keys, err := existing.Get([]byte("red")); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
				t.Errorf("existing index after the refused re-create: Get = %q, %v; want member/1", keys, err)
			}
		})
	}
}
