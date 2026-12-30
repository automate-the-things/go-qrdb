// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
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
	barrier := sealtest.UnsealedBarrier(t)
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
		{"index page", index.IndexPageRequest{IndexName: "by_team", Limit: 1}, index.IndexPageRequest{IndexName: "absent", Limit: 1}},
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

// TestPebbleStateMachine_SealedStoreRefusesIndexList proves the index list
// and index definition Lookups refuse on a sealed store. The index create half lives in
// TestPebbleStateMachine_IndexCreateRefusesBarrierSealedAfterAdmission
// (sealed_index_gate_test.go): an Update sealed before admission refuses at
// admission whatever the create handler does, so it must seal after.
func TestPebbleStateMachine_SealedStoreRefusesIndexList(t *testing.T) {
	s, _ := openSealedStateMachine(t)
	_, err := s.Lookup(context.Background(), index.IndexListRequest{})
	wantSealed(t, "Lookup index list", err)
	for _, name := range []string{"by_team", "absent"} {
		_, err := s.Lookup(context.Background(), index.IndexDefinitionRequest{IndexName: name})
		wantSealed(t, "Lookup index definition "+name, err)
	}
}

// TestMVCCStateMachine_SealedStoreRefusesSnapshotHashAndDigest proves the
// default raft state machine's full-state reads refuse with a *SealedError
// once the at-rest barrier is sealed: PrepareSnapshot, SaveSnapshot of a
// snapshot prepared before the seal, GetHash and the state digest Lookup
// (#1798). The same MVCCStateMachine backs a standalone store and every raft
// replica (ruling 1350), so the refusal holds in both modes.
func TestMVCCStateMachine_SealedStoreRefusesSnapshotHashAndDigest(t *testing.T) {
	barrier := sealtest.UnsealedBarrier(t)
	var opts pebble.Options
	store.WithEncryptor(atrest.New(barrier))(&opts)
	s := store.NewMVCCStateMachine(&opts)
	ctx := context.Background()
	if _, err := s.Open(ctx, t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	put, err := protocol.EncodeMVCCPut([]byte("member/1"), []byte("red"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(ctx, []sm.Entry{{Index: 1, Cmd: put}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if _, err := s.GetHash(); err != nil {
		t.Fatalf("GetHash before seal: %v", err)
	}
	if _, err := s.Lookup(ctx, statedigest.Query{}); err != nil {
		t.Fatalf("digest Lookup before seal: %v", err)
	}
	snap, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot before seal: %v", err)
	}
	if err := barrier.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}

	_, err = s.PrepareSnapshot()
	wantSealed(t, "PrepareSnapshot", err)
	err = s.SaveSnapshot(ctx, snap, io.Discard, make(chan struct{}))
	wantSealed(t, "SaveSnapshot of a snapshot prepared before the seal", err)
	_, err = s.GetHash()
	wantSealed(t, "GetHash", err)
	_, err = s.Lookup(ctx, statedigest.Query{})
	wantSealed(t, "Lookup state digest", err)
}

// TestPebbleStateMachine_ReadsRaceNoReopen drives Lookup (point and digest),
// PrepareSnapshot and SaveSnapshot while another goroutine closes and reopens
// the state machine. Under -race it proves the reads take the store's seal
// watch under s.mu, paired with the database they read, rather than reading
// s.seals unlocked while Open replaces it (#1798).
func TestPebbleStateMachine_ReadsRaceNoReopen(t *testing.T) {
	s := store.NewPebbleStateMachine(&pebble.Options{})
	ctx := context.Background()
	dir := t.TempDir()
	if _, err := s.Open(ctx, dir, nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = s.Lookup(ctx, "k")
			_, _ = s.Lookup(ctx, statedigest.Query{})
			if snap, err := s.PrepareSnapshot(); err == nil {
				_ = s.SaveSnapshot(ctx, snap, io.Discard, make(chan struct{}))
			}
		}
	}()
	for i := 0; i < 20; i++ {
		// Close may report the reader's prepared, not yet saved snapshot as
		// leaked; the database closes regardless, and the save that follows
		// is refused as a snapshot of a closed store.
		_ = s.Close(ctx)
		if _, err := s.Open(ctx, dir, nil); err != nil {
			t.Fatalf("Open %d: %v", i, err)
		}
	}
	close(stop)
	<-readerDone
}
