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

package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// createVectorNamespace writes a vector namespace record, a key under
// vector.KeyPrefix that no client command may name.
func createVectorNamespace(t *testing.T, eng *MVCCEngine, index uint64) {
	t.Helper()
	results := make([]sm.Result, 1)
	create := mustEncodeVector(protocol.EncodeVectorNamespaceCreate(protocol.VectorNamespaceCreateParams{Name: "ns", Dimension: 1}))
	if err := eng.Update(context.Background(), []sm.Entry{{Index: index, Cmd: create}}, results); err != nil {
		t.Fatalf("vector namespace create: %v", err)
	}
	if msg, ok := protocol.DecodeAppError(results[0].Data); ok {
		t.Fatalf("vector namespace create refused: %s", msg)
	}
}

// wantForgedRefusal checks that a move answered a refusal naming the
// vector-namespace key, as a result and not as an apply failure.
func wantForgedRefusal(t *testing.T, err error, res sm.Result, key string) {
	t.Helper()
	if err != nil {
		t.Fatalf("Update: %v, want the refusal encoded as a result", err)
	}
	msg, refused := protocol.DecodeAppError(res.Data)
	if !refused || !strings.Contains(msg, key) {
		t.Fatalf("result = %+v (%q), want a refusal naming %q", res, msg, key)
	}
}

// A move whose rewritten source key lands in the vector namespace is
// refused before anything is staged: the source stays and nothing moves.
func TestMVCCEngine_MovePrefix_RefusesForgedDestinationKey(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/ec:1")
	before := eng.Store().CurrentRevision()

	results := make([]sm.Result, 1)
	err := eng.Update(context.Background(), []sm.Entry{movePrefixEntry(t, 10, "s/", "__v", 1, nil)}, results)
	wantForgedRefusal(t, err, results[0], vector.KeyPrefix+"1")
	if got := eng.Store().CurrentRevision(); got != before {
		t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
	}
	if !mvccLive(t, eng, "s/ec:1") {
		t.Fatal("a refused move removed its source key")
	}
}

// An extra op naming a vector-namespace key refuses the whole move.
func TestMVCCEngine_MovePrefix_RefusesForgedExtraKey(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/a")
	before := eng.Store().CurrentRevision()

	results := make([]sm.Result, 1)
	err := eng.Update(context.Background(), []sm.Entry{
		movePrefixEntry(t, 10, "s/", "p/", 1, nil, [2]string{vector.KeyPrefix + "x", "v"}),
	}, results)
	wantForgedRefusal(t, err, results[0], vector.KeyPrefix+"x")
	if got := eng.Store().CurrentRevision(); got != before {
		t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
	}
	if !mvccLive(t, eng, "s/a") || mvccLive(t, eng, "p/a") {
		t.Fatal("a refused move moved a key")
	}
}

// A vector record under the source prefix is not a movable key: the move
// counts and moves the client keys beside it and leaves the record alone.
func TestMVCCEngine_MovePrefix_LeavesVectorRecords(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	createVectorNamespace(t, eng, 1)
	// The namespace record lies in storage directly; a key of the same
	// namespace placed among the versioned keys is one the move's scan reaches.
	record := string(vector.NamespaceKey("ns"))
	if _, err := eng.Store().Put([]byte(record), []byte("v"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(2, []byte("_a"), []byte("v"), 0)})

	res := applyMVCCEntries(t, eng, []sm.Entry{movePrefixEntry(t, 3, "_", "p/", 1, nil)})
	if msg, refused := protocol.DecodeAppError(res[0].Data); refused {
		t.Fatalf("move refused: %s", msg)
	}
	if mvccLive(t, eng, "_a") || !mvccLive(t, eng, "p/a") {
		t.Fatal("the client key under the source did not move")
	}
	if mvccLive(t, eng, "p/"+record[1:]) {
		t.Fatal("a vector record was moved")
	}
	if !mvccLive(t, eng, record) {
		t.Fatal("the move removed the vector record")
	}
	if data, err := stg.Get([]byte(record)); err != nil || len(data) == 0 {
		t.Fatalf("the namespace record after the move = %q, %v; want it unchanged", data, err)
	}
}

func TestMoveSourceChangedError_Message(t *testing.T) {
	keyed := (&MoveSourceChangedError{Key: []byte("s/a")}).Error()
	if !strings.Contains(keyed, `"s/a"`) {
		t.Fatalf("message %q does not name the key", keyed)
	}
	counted := (&MoveSourceChangedError{Validated: 3, Staged: 2}).Error()
	if !strings.Contains(counted, "validated 3") || !strings.Contains(counted, "staged 2") {
		t.Fatalf("message %q does not carry both counts", counted)
	}
}

func TestIndexResyncError_MessageAndUnwrap(t *testing.T) {
	applyErr := errors.New("apply boom")
	restoreErr := errors.New("restore boom")
	err := &IndexResyncError{ApplyErr: applyErr, RestoreErr: restoreErr}
	if msg := err.Error(); !strings.Contains(msg, "apply boom") || !strings.Contains(msg, "restore boom") {
		t.Fatalf("message %q does not carry both causes", msg)
	}
	if !errors.Is(err, applyErr) {
		t.Fatal("IndexResyncError does not unwrap to its apply error")
	}
}

func TestMVCCEngine_LogsReturnsConfiguredChain(t *testing.T) {
	chain := vlog.NewChain()
	eng, stg := newMVCCEngine(t, WithMVCCLogs(chain))
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	if eng.Logs() != chain {
		t.Fatal("Logs does not return the configured chain")
	}
}

// UpdateEntriesWith applies through the caller's reader and batch: the
// write is visible once the caller commits the batch, and a unique index
// read during the apply goes through that reader.
func TestMVCCEngine_UpdateEntriesWithReader(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	idxCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", protocol.IndexCreateOptions{Unique: true}))
	if err := eng.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: idxCmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("index create: %v", err)
	}
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(2, []byte("user:1"), []byte(`{"email":"a@example.com"}`), 0)})

	b := stg.Batch()
	defer func() { _ = b.Close() }()
	results := make([]sm.Result, 2)
	_, _, err := eng.UpdateEntriesWith(stg, b, []sm.Entry{
		mvccPutEntry(3, []byte("user:2"), []byte(`{"email":"b@example.com"}`), 0),
		mvccPutEntry(4, []byte("user:3"), []byte(`{"email":"a@example.com"}`), 0),
	}, results)
	if err != nil {
		t.Fatalf("UpdateEntriesWith: %v", err)
	}
	if _, refused := protocol.DecodeAppError(results[1].Data); !refused {
		t.Fatalf("result = %+v, want a unique-index refusal", results[1])
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if !mvccLive(t, eng, "user:2") || mvccLive(t, eng, "user:3") {
		t.Fatal("UpdateEntriesWith did not apply the unique put alone")
	}
}

// A verifiable-log append applied through UpdateEntriesWith reads the log
// head through the caller's reader: the second append in one batch sees
// the first, and the committed head counts both.
func TestMVCCEngine_UpdateEntriesWithReaderVerifiableLog(t *testing.T) {
	eng, stg := newMVCCEngine(t, WithMVCCLogs(vlog.NewChain()))
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	applyMVCCEntries(t, eng, []sm.Entry{vlogCreateEntry(1)})

	b := stg.Batch()
	defer func() { _ = b.Close() }()
	results := make([]sm.Result, 1)
	if _, _, err := eng.UpdateEntriesWith(stg, b, []sm.Entry{vlogAppendEntry(2, "a", "b")}, results); err != nil {
		t.Fatalf("UpdateEntriesWith: %v", err)
	}
	if msg, refused := protocol.DecodeAppError(results[0].Data); refused {
		t.Fatalf("append refused: %s", msg)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if head := lookupHead(t, eng); head.Size != 2 {
		t.Fatalf("head size = %d, want 2", head.Size)
	}
}
