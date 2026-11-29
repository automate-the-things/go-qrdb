// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-only

package store_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statedigest"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
)

// openSealedStateMachine opens a PebbleStateMachine over a store the at-rest
// barrier encrypts, writes one record and one index over it, takes a snapshot
// context, and then seals the barrier. It returns the state machine and the
// snapshot context prepared while the barrier was still unsealed.
func openSealedStateMachine(t *testing.T) (*store.PebbleStateMachine, interface{}) {
	t.Helper()
	barrier := newTestBarrier(t, t.TempDir())
	var opts pebble.Options
	store.WithEncryptor(atrest.New(barrier))(&opts)
	s := store.NewPebbleStateMachine(&opts)
	ctx := context.Background()
	if _, err := s.Open(ctx, t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	create, err := protocol.EncodeIndexCreateOpts("by_team", "team", protocol.IndexCreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	put, err := protocol.EncodeMVCCPut([]byte("member/1"), []byte(`{"team":"red"}`), 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(ctx, []sm.Entry{{Index: 1, Cmd: create}, {Index: 2, Cmd: put}}, make([]sm.Result, 2)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if v, err := s.BytesLookup([]byte("member/1")); err != nil || len(v) == 0 {
		t.Fatalf("BytesLookup before seal = %q, %v; want the record", v, err)
	}
	snap, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot before seal: %v", err)
	}
	if err := barrier.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return s, snap
}

func wantSealed(t *testing.T, what string, err error) {
	t.Helper()
	var sealed *pebbleStorage.SealedError
	if !errors.As(err, &sealed) {
		t.Errorf("%s on a sealed store = %v; want a *SealedError", what, err)
	}
}

// TestPebbleStateMachine_SealedStoreRefusesReads proves every read a
// PebbleStateMachine serves refuses with a *SealedError once the barrier is
// sealed, for a present and an absent key alike, so a sealed store neither
// serves data nor answers whether a key exists (#1798).
func TestPebbleStateMachine_SealedStoreRefusesReads(t *testing.T) {
	s, snap := openSealedStateMachine(t)
	ctx := context.Background()

	for _, tc := range []struct {
		name    string
		present interface{}
		absent  interface{}
	}{
		{"get []byte", []byte("member/1"), []byte("absent/1")},
		{"get string", "member/1", "absent/1"},
		{"list", kv.ListQuery{Prefix: "member/"}, kv.ListQuery{Prefix: "absent/"}},
		{"prefix", &statemachine.PrefixQuery{Prefix: []byte("member/")}, &statemachine.PrefixQuery{Prefix: []byte("absent/")}},
		{"index get", index.IndexQueryRequest{IndexName: "by_team", Value: []byte("red")}, index.IndexQueryRequest{IndexName: "by_team", Value: []byte("blue")}},
		{"index scan", index.IndexScanRequest{IndexName: "by_team", Start: []byte("a"), End: []byte("z")}, index.IndexScanRequest{IndexName: "by_team", Start: []byte("x"), End: []byte("y")}},
		{"state digest", statedigest.Query{}, statedigest.Query{}},
	} {
		_, err := s.Lookup(ctx, tc.present)
		wantSealed(t, "Lookup "+tc.name+" (present)", err)
		_, err = s.Lookup(ctx, tc.absent)
		wantSealed(t, "Lookup "+tc.name+" (absent)", err)
	}

	_, err := s.BytesLookup([]byte("member/1"))
	wantSealed(t, "BytesLookup (present)", err)
	_, err = s.BytesLookup([]byte("absent/1"))
	wantSealed(t, "BytesLookup (absent)", err)

	_, err = s.GetHash()
	wantSealed(t, "GetHash", err)

	_, err = s.PrepareSnapshot()
	wantSealed(t, "PrepareSnapshot", err)

	err = s.SaveSnapshot(ctx, snap, io.Discard, make(chan struct{}))
	wantSealed(t, "SaveSnapshot", err)
}

// TestPebbleStateMachine_SealedStoreRefusesIndexCreate proves an index create
// applied on a sealed store refuses before it scans the store for its
// backfill or rescope check.
func TestPebbleStateMachine_SealedStoreRefusesIndexCreate(t *testing.T) {
	s, _ := openSealedStateMachine(t)
	create, err := protocol.EncodeIndexCreateOpts("by_team2", "team", protocol.IndexCreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	err = s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: create}}, make([]sm.Result, 1))
	wantSealed(t, "Update index create", err)
	_, err = s.Lookup(context.Background(), index.IndexListRequest{})
	wantSealed(t, "Lookup index list", err)
}
