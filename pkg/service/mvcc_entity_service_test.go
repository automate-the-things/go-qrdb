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

package service

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// PutEntity tests
// ---------------------------------------------------------------------------

func TestMVCCKVService_PutEntity_Success(t *testing.T) {
	var capturedCmd []byte

	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			capturedCmd = make([]byte, len(cmd))
			copy(capturedCmd, cmd)
			return sm.Result{Value: 1}, nil
		},
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			if _, ok := query.(MVCCRevisionQuery); ok {
				return int64(10), nil
			}
			return nil, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	resp, err := svc.PutEntity(context.Background(), &PutEntityRequest{
		EntityType: "user",
		ID:         "u42",
		Data:       []byte(`{"name":"alice"}`),
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if resp.Revision != 10 {
		t.Fatalf("expected revision 10, got %d", resp.Revision)
	}
	if resp.Timestamp <= 0 {
		t.Fatal("expected positive timestamp")
	}

	// Verify the key was encoded as "user/u42".
	expected := mustEncode(protocol.EncodeMVCCPut([]byte("user/u42"), []byte(`{"name":"alice"}`), 0))
	if len(capturedCmd) != len(expected) {
		t.Fatalf("expected cmd length %d, got %d", len(expected), len(capturedCmd))
	}
}

func TestMVCCKVService_PutEntity_EmptyType(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)

	_, err := svc.PutEntity(context.Background(), &PutEntityRequest{
		EntityType: "",
		ID:         "u1",
		Data:       []byte("data"),
	})
	if err == nil {
		t.Fatal("expected error for empty entity type, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_PutEntity_EmptyID(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)

	_, err := svc.PutEntity(context.Background(), &PutEntityRequest{
		EntityType: "user",
		ID:         "",
		Data:       []byte("data"),
	})
	if err == nil {
		t.Fatal("expected error for empty ID, got nil")
	}

	var emptyIDErr *EntityEmptyIDError
	if !errors.As(err, &emptyIDErr) {
		t.Fatalf("expected *EntityEmptyIDError, got %T: %v", err, err)
	}
	if emptyIDErr.EntityType != "user" {
		t.Fatalf("expected EntityType 'user', got %q", emptyIDErr.EntityType)
	}
}

func TestMVCCKVService_PutEntity_EmptyData(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)

	_, err := svc.PutEntity(context.Background(), &PutEntityRequest{
		EntityType: "user",
		ID:         "u1",
		Data:       nil,
	})
	if err == nil {
		t.Fatal("expected error for nil data, got nil")
	}

	var emptyDataErr *EntityEmptyDataError
	if !errors.As(err, &emptyDataErr) {
		t.Fatalf("expected *EntityEmptyDataError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_PutEntity_ProposeError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       1,
				LeaderID:      2,
				LeaderAddress: "10.0.0.2:9100",
			}
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.PutEntity(context.Background(), &PutEntityRequest{
		EntityType: "user",
		ID:         "u1",
		Data:       []byte("payload"),
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// GetEntity tests
// ---------------------------------------------------------------------------

func TestMVCCKVService_GetEntity_Success(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			switch query.(type) {
			case MVCCGetQuery:
				return &KeyValue{
					Key:   []byte("config/c1"),
					Value: []byte(`{"ttl":60}`),
				}, nil
			case MVCCRevisionQuery:
				return int64(25), nil
			}
			return nil, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	resp, err := svc.GetEntity(context.Background(), &GetEntityRequest{
		EntityType: "config",
		ID:         "c1",
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if string(resp.Data) != `{"ttl":60}` {
		t.Fatalf("expected data '{\"ttl\":60}', got %q", resp.Data)
	}
	if resp.Revision != 25 {
		t.Fatalf("expected revision 25, got %d", resp.Revision)
	}
	if resp.Timestamp <= 0 {
		t.Fatal("expected positive timestamp")
	}
}

func TestMVCCKVService_GetEntity_EmptyType(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)

	_, err := svc.GetEntity(context.Background(), &GetEntityRequest{
		EntityType: "",
		ID:         "c1",
	})
	if err == nil {
		t.Fatal("expected error for empty entity type, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetEntity_EmptyID(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)

	_, err := svc.GetEntity(context.Background(), &GetEntityRequest{
		EntityType: "config",
		ID:         "",
	})
	if err == nil {
		t.Fatal("expected error for empty ID, got nil")
	}

	var emptyIDErr *EntityEmptyIDError
	if !errors.As(err, &emptyIDErr) {
		t.Fatalf("expected *EntityEmptyIDError, got %T: %v", err, err)
	}
	if emptyIDErr.EntityType != "config" {
		t.Fatalf("expected EntityType 'config', got %q", emptyIDErr.EntityType)
	}
}

func TestMVCCKVService_GetEntity_ReadError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			if _, ok := query.(MVCCGetQuery); ok {
				return nil, &mockKeyNotFoundError{key: "session/s99"}
			}
			return nil, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetEntity(context.Background(), &GetEntityRequest{
		EntityType: "session",
		ID:         "s99",
	})
	if err == nil {
		t.Fatal("expected error for missing key, got nil")
	}

	var knf *KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Fatalf("expected *KeyNotFoundError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// DeleteEntity tests
// ---------------------------------------------------------------------------

func TestMVCCKVService_DeleteEntity_Success(t *testing.T) {
	var capturedCmd []byte

	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			capturedCmd = make([]byte, len(cmd))
			copy(capturedCmd, cmd)
			return sm.Result{}, nil
		},
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			if _, ok := query.(MVCCRevisionQuery); ok {
				return int64(30), nil
			}
			return nil, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	resp, err := svc.DeleteEntity(context.Background(), &DeleteEntityRequest{
		EntityType: "session",
		ID:         "s1",
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if !resp.Deleted {
		t.Fatal("expected Deleted=true")
	}
	if resp.Revision != 30 {
		t.Fatalf("expected revision 30, got %d", resp.Revision)
	}

	// Verify the key was encoded as "session/s1".
	expected := mustEncode(protocol.EncodeMVCCDelete([]byte("session/s1")))
	if len(capturedCmd) != len(expected) {
		t.Fatalf("expected cmd length %d, got %d", len(expected), len(capturedCmd))
	}
}

func TestMVCCKVService_DeleteEntity_EmptyType(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)

	_, err := svc.DeleteEntity(context.Background(), &DeleteEntityRequest{
		EntityType: "",
		ID:         "s1",
	})
	if err == nil {
		t.Fatal("expected error for empty entity type, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_DeleteEntity_EmptyID(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)

	_, err := svc.DeleteEntity(context.Background(), &DeleteEntityRequest{
		EntityType: "session",
		ID:         "",
	})
	if err == nil {
		t.Fatal("expected error for empty ID, got nil")
	}

	var emptyIDErr *EntityEmptyIDError
	if !errors.As(err, &emptyIDErr) {
		t.Fatalf("expected *EntityEmptyIDError, got %T: %v", err, err)
	}
	if emptyIDErr.EntityType != "session" {
		t.Fatalf("expected EntityType 'session', got %q", emptyIDErr.EntityType)
	}
}

func TestMVCCKVService_DeleteEntity_ProposeError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, errors.New("raft timeout")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.DeleteEntity(context.Background(), &DeleteEntityRequest{
		EntityType: "user",
		ID:         "u1",
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// ListEntities tests
// ---------------------------------------------------------------------------

func TestMVCCKVService_ListEntities_Success(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			if _, ok := query.(MVCCRangeQuery); ok {
				return &MVCCRangeResult{
					KeyValues: []*KeyValue{
						{Key: []byte("user/alice")},
						{Key: []byte("user/bob")},
						{Key: []byte("user/charlie")},
					},
					Revision: 50,
				}, nil
			}
			return nil, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	resp, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "user",
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if len(resp.Keys) != 3 {
		t.Fatalf("expected 3 keys, got %d", len(resp.Keys))
	}
	// Keys should have the "user/" prefix stripped.
	if resp.Keys[0] != "alice" || resp.Keys[1] != "bob" || resp.Keys[2] != "charlie" {
		t.Fatalf("unexpected keys: %v", resp.Keys)
	}
	if resp.TotalCount != 3 {
		t.Fatalf("expected TotalCount 3, got %d", resp.TotalCount)
	}
}

func TestMVCCKVService_ListEntities_EmptyType(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)

	_, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "",
	})
	if err == nil {
		t.Fatal("expected error for empty entity type, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ListEntities_ReadError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("storage unavailable")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "user",
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ListEntities_WithPrefix(t *testing.T) {
	var capturedQuery interface{}

	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			capturedQuery = query
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("user/admin_alice")},
					{Key: []byte("user/admin_bob")},
				},
				Revision: 10,
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	resp, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "user",
		Prefix:     "admin_",
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	// Verify prefix was appended to entity prefix in the range query.
	rq, ok := capturedQuery.(MVCCRangeQuery)
	if !ok {
		t.Fatalf("expected MVCCRangeQuery, got %T", capturedQuery)
	}
	if string(rq.Start) != "user/admin_" {
		t.Fatalf("expected start 'user/admin_', got %q", string(rq.Start))
	}

	// Keys should still have "user/" prefix stripped.
	if len(resp.Keys) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(resp.Keys))
	}
	if resp.Keys[0] != "admin_alice" || resp.Keys[1] != "admin_bob" {
		t.Fatalf("unexpected keys: %v", resp.Keys)
	}
}

func TestMVCCKVService_ListEntities_Pagination(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("item/a")},
					{Key: []byte("item/b")},
					{Key: []byte("item/c")},
					{Key: []byte("item/d")},
					{Key: []byte("item/e")},
				},
				Revision: 20,
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)

	// First page: 2 items.
	resp, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "item",
		PageSize:   2,
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(resp.Keys) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(resp.Keys))
	}
	if resp.Keys[0] != "a" || resp.Keys[1] != "b" {
		t.Fatalf("unexpected first page keys: %v", resp.Keys)
	}
	if resp.NextPageToken == "" {
		t.Fatal("expected non-empty NextPageToken for partial page")
	}
	if resp.TotalCount != 5 {
		t.Fatalf("expected TotalCount 5, got %d", resp.TotalCount)
	}

	// Second page using the token.
	resp2, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "item",
		PageSize:   2,
		PageToken:  resp.NextPageToken,
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(resp2.Keys) != 2 {
		t.Fatalf("expected 2 keys on second page, got %d", len(resp2.Keys))
	}
	if resp2.Keys[0] != "c" || resp2.Keys[1] != "d" {
		t.Fatalf("unexpected second page keys: %v", resp2.Keys)
	}

	// Third page: last item, no next token.
	resp3, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "item",
		PageSize:   2,
		PageToken:  resp2.NextPageToken,
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(resp3.Keys) != 1 {
		t.Fatalf("expected 1 key on last page, got %d", len(resp3.Keys))
	}
	if resp3.Keys[0] != "e" {
		t.Fatalf("unexpected last page key: %v", resp3.Keys)
	}
	if resp3.NextPageToken != "" {
		t.Fatalf("expected empty NextPageToken on last page, got %q", resp3.NextPageToken)
	}
}

func TestMVCCKVService_ListEntities_InvalidPageToken(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("user/a")},
				},
				Revision: 1,
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "user",
		PageToken:  "not-a-number",
	})
	if err == nil {
		t.Fatal("expected error for invalid page token, got nil")
	}

	var tokenErr *InvalidPageTokenError
	if !errors.As(err, &tokenErr) {
		t.Fatalf("expected *InvalidPageTokenError, got %T: %v", err, err)
	}
	if tokenErr.Token != "not-a-number" {
		t.Fatalf("expected token 'not-a-number', got %q", tokenErr.Token)
	}
}

func TestMVCCKVService_ListEntities_PageTokenBeyondRange(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("user/a")},
					{Key: []byte("user/b")},
				},
				Revision: 1,
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	resp, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "user",
		PageToken:  "999",
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(resp.Keys) != 0 {
		t.Fatalf("expected 0 keys for out-of-range token, got %d", len(resp.Keys))
	}
}

func TestMVCCKVService_ListEntities_EmptyResult(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{},
				Revision:  0,
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	resp, err := svc.ListEntities(context.Background(), &ListEntitiesRequest{
		EntityType: "user",
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(resp.Keys) != 0 {
		t.Fatalf("expected 0 keys, got %d", len(resp.Keys))
	}
	if resp.TotalCount != 0 {
		t.Fatalf("expected TotalCount 0, got %d", resp.TotalCount)
	}
	if resp.NextPageToken != "" {
		t.Fatalf("expected empty NextPageToken, got %q", resp.NextPageToken)
	}
}

// mustEncode unwraps an encoder's (command, error) pair for tests whose
// inputs are small and fixed. An error here is a TEST bug -- the encoders
// refuse only values their length fields cannot describe -- so it fails
// loudly rather than being threaded through every call site.
func mustEncode(cmd []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return cmd
}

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

// TestMVCCKVService_Compact_RawServiceRefusesAndProposesNothing pins the
// removal of the store-global compaction: the raw shard service is shared by
// every prefix-isolated tenant, and compacting it whole discarded every
// tenant's history. It now refuses without proposing anything.
func TestMVCCKVService_Compact_RawServiceRefusesAndProposesNothing(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	svc := NewMVCCKVService(host, 1)

	err := svc.Compact(context.Background(), 100)
	var scope *CompactScopeRequiredError
	if !errors.As(err, &scope) {
		t.Fatalf("Compact = %v (%T), want *CompactScopeRequiredError", err, err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("a store-global compaction was proposed: %v", *cmds)
	}
}

func TestMVCCKVService_CompactPrefix_RefusesRevisionBelowOneWithoutProposing(t *testing.T) {
	for _, rev := range []int64{0, -7} {
		host, cmds := recordingHost(sm.Result{})
		err := NewMVCCKVService(host, 1).(PrefixCompactor).CompactPrefix(context.Background(), "acme/app/", rev)
		var invalid *CompactRevisionInvalidError
		if !errors.As(err, &invalid) || invalid.Revision != rev {
			t.Fatalf("CompactPrefix(%d) = %v (%T)", rev, err, err)
		}
		if len(*cmds) != 0 {
			t.Fatalf("CompactPrefix(%d) proposed %v", rev, *cmds)
		}
	}
}

// TestMVCCKVService_CompactPrefix_WaitsForTheFeatureGate: a group that may
// hold a replica unable to apply OpMVCCCompactPrefix is never sent it.
func TestMVCCKVService_CompactPrefix_WaitsForTheFeatureGate(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{})
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: false}}

	err := NewMVCCKVService(host, 1).(PrefixCompactor).CompactPrefix(context.Background(), "acme/app/", 5)
	var gate *feature.NotActiveError
	if !errors.As(err, &gate) || gate.Feature != featuregate.PrefixCompaction || gate.ShardID != 1 {
		t.Fatalf("CompactPrefix before the gate opened = %v (%T)", err, err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("proposed before the gate opened: %v", *cmds)
	}
	if len(host.asked) != 1 || host.asked[0] != featuregate.PrefixCompaction {
		t.Fatalf("gate asked about %v, want [%s]", host.asked, featuregate.PrefixCompaction)
	}

	host.enabled[1] = true
	if err := NewMVCCKVService(host, 1).(PrefixCompactor).CompactPrefix(context.Background(), "acme/app/", 5); err != nil {
		t.Fatalf("CompactPrefix after the gate opened: %v", err)
	}
	want := keepMetadata(mustEncode(protocol.EncodeMVCCCompactPrefix([]byte("acme/app/"), 5)))
	if len(*cmds) != 1 || !bytes.Equal((*cmds)[0], want) {
		t.Fatalf("proposed %v, want exactly %v", *cmds, want)
	}
}

// TestMVCCKVService_CompactPrefix_TypesTheStateMachinesRefusals: the state
// machine re-checks the revision at apply and answers a refusal in the
// result; each reason reaches the caller as its own typed error.
func TestMVCCKVService_CompactPrefix_TypesTheStateMachinesRefusals(t *testing.T) {
	tests := []struct {
		name   string
		result []byte
		check  func(error) bool
	}{
		{
			name:   "already compacted",
			result: protocol.EncodeCompactRefusal(protocol.CompactRefusalCompacted, 4, 9),
			check: func(err error) bool {
				var e *RevisionCompactedError
				return errors.As(err, &e) && e.Requested == 4 && e.Compacted == 9
			},
		},
		{
			name:   "future revision",
			result: protocol.EncodeCompactRefusal(protocol.CompactRefusalFuture, 40, 9),
			check: func(err error) bool {
				var e *CompactRevisionFutureError
				return errors.As(err, &e) && e.Requested == 40 && e.Current == 9
			},
		},
		{
			name:   "invalid revision",
			result: protocol.EncodeCompactRefusal(protocol.CompactRefusalInvalid, 3, 0),
			check: func(err error) bool {
				var e *CompactRevisionInvalidError
				return errors.As(err, &e) && e.Revision == 3
			},
		},
		{
			// A reason this binary does not know is still an error -- the
			// generic invalid-command refusal -- never a success.
			name:   "unknown reason",
			result: protocol.EncodeCompactRefusal(protocol.CompactRefusalReason(200), 3, 0),
			check: func(err error) bool {
				var e *CommandRejectedError
				return errors.As(err, &e)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			host, _ := recordingHost(sm.Result{Data: tt.result})
			err := NewMVCCKVService(host, 1).(PrefixCompactor).CompactPrefix(context.Background(), "acme/app/", 4)
			if !tt.check(err) {
				t.Fatalf("CompactPrefix = %v (%T)", err, err)
			}
		})
	}
}

func TestCompactErrors_Messages(t *testing.T) {
	for _, err := range []error{
		&CompactScopeRequiredError{},
		&CompactRevisionInvalidError{Revision: -1},
		&CompactRevisionFutureError{Requested: 9, Current: 3},
		&CompactPrefixInvalidError{Prefix: "acme/"},
	} {
		if msg := err.Error(); len(msg) < len("service: ") || msg[:len("service: ")] != "service: " {
			t.Errorf("%T.Error() = %q, want a service: prefix", err, msg)
		}
	}
}

// TestMVCCKVService_CompactPrefix_RefusesAnUnsafePrefix: a prefix compaction
// is of exactly one database's keyspace -- a "<tenant>/<database>/" namespace,
// or "" for a store that is one database's own (a dedicated raft group). Any
// other prefix could span many databases ("acme/" is every database of acme,
// "acme/ap" is acme/app/ and acme/apples/) or part of one, and is refused
// before anything is proposed.
func TestMVCCKVService_CompactPrefix_RefusesAnUnsafePrefix(t *testing.T) {
	for _, prefix := range []string{"acme/", "acme/ap", "acme/app", "acme/app/deeper/", "/app/", "acme//", "p/"} {
		host, cmds := recordingHost(sm.Result{})
		err := NewMVCCKVService(host, 1).(PrefixCompactor).CompactPrefix(context.Background(), prefix, 5)
		var unsafe *CompactPrefixInvalidError
		if !errors.As(err, &unsafe) || unsafe.Prefix != prefix {
			t.Fatalf("CompactPrefix(%q) = %v (%T), want *CompactPrefixInvalidError", prefix, err, err)
		}
		if len(*cmds) != 0 {
			t.Fatalf("CompactPrefix(%q) proposed %v", prefix, *cmds)
		}
	}
	for _, prefix := range []string{"acme/app/", "system/system/"} {
		host, cmds := recordingHost(sm.Result{Value: 1})
		if err := NewMVCCKVService(host, 1).(PrefixCompactor).CompactPrefix(context.Background(), prefix, 5); err != nil {
			t.Fatalf("CompactPrefix(%q) = %v", prefix, err)
		}
		if len(*cmds) != 1 {
			t.Fatalf("CompactPrefix(%q) proposed %d commands", prefix, len(*cmds))
		}
	}
}

// TestMVCCKVService_EmptyPrefixOnlyOnADedicatedStore: the empty prefix is a
// whole store. On a store many databases share -- the system shard, a
// volume tenant's host -- that is every database at once, so it is refused,
// for a compaction and for a compaction-state record alike, and nothing is
// proposed. Only a store that is one database's own keyspace (a dedicated
// raft group, WithDedicatedKeyspace) takes it.
func TestMVCCKVService_EmptyPrefixOnlyOnADedicatedStore(t *testing.T) {
	host, cmds := recordingHost(sm.Result{Value: 1})
	shared := NewMVCCKVService(host, 1).(*MVCCKVService)
	var unsafe *CompactPrefixInvalidError
	if err := shared.CompactPrefix(context.Background(), "", 5); !errors.As(err, &unsafe) {
		t.Fatalf("CompactPrefix(\"\") on a shared store = %v, want *CompactPrefixInvalidError", err)
	}
	if err := shared.SetCompactionPolicy(context.Background(), "", compaction.Binding{
		Policy: &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 1},
	}); !errors.As(err, &unsafe) {
		t.Fatalf("SetCompactionPolicy(\"\") on a shared store = %v, want *CompactPrefixInvalidError", err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("a shared store proposed %d commands for the empty prefix", len(*cmds))
	}

	host, cmds = recordingHost(sm.Result{Value: 1})
	dedicated := NewMVCCKVService(host, 1, WithDedicatedKeyspace()).(*MVCCKVService)
	if err := dedicated.CompactPrefix(context.Background(), "", 5); err != nil {
		t.Fatalf("CompactPrefix(\"\") on a dedicated store = %v", err)
	}
	if len(*cmds) != 1 {
		t.Fatalf("a dedicated store proposed %d commands, want 1", len(*cmds))
	}
}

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

// leasedPutHost applies a lease-attached put and answers the revision
// read-back the way the configured state machine does: readBack is what a
// state machine WITH revision history returns, and readErr is how one
// without it refuses the query.
func leasedPutHost(result sm.Result, readBack *KeyValue, readErr error) (*mockHost, *[][]byte, *int) {
	var cmds [][]byte
	reads := 0
	record := func(cmd []byte) { cmds = append(cmds, append([]byte(nil), cmd...)) }
	return &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			record(cmd)
			return result, nil
		},
		proposeWithModeFn: func(_ context.Context, _ uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
			record(cmd)
			return result, nil
		},
		syncReadFn: func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
			reads++
			if _, ok := q.(MVCCGetAtRevisionQuery); !ok {
				return nil, errors.New("unexpected query")
			}
			if readErr != nil {
				return nil, readErr
			}
			return readBack, nil
		},
	}, &cmds, &reads
}

// On a state machine the composer declared has no revision history -- the
// default pebble one -- the lease-attached put applies, and PutWithLease
// reports what it wrote without any read-back: the state machine could not
// serve one. This is what lease-backed registrations (dynamic membership,
// feature advertisements) need on that state machine.
func TestMVCCKVService_PutWithLeaseWithoutRevisionHistory(t *testing.T) {
	// The pebble state machine answers a lease-attached put with the
	// value's length, not a revision, and refuses every revision query.
	host, cmds, reads := leasedPutHost(sm.Result{Value: 5}, nil, &fakeUnsupportedQueryTypeError{unsupported: true})
	svc := NewMVCCKVService(host, 1, WithoutRevisionHistory())
	if svc.(RevisionHistoryReporter).KeepsRevisionHistory() {
		t.Fatal("a service declared WithoutRevisionHistory reports revision history")
	}

	for name, put := range map[string]func() (*KeyValue, error){
		"PutWithLease": func() (*KeyValue, error) {
			return svc.PutWithLease(context.Background(), "k", []byte("hello"), 7)
		},
		"PutWithLeaseAndMode": func() (*KeyValue, error) {
			return svc.PutWithLeaseAndMode(context.Background(), "k", []byte("hello"), 7, writemode.Sync)
		},
	} {
		kv, err := put()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if string(kv.Key) != "k" || !bytes.Equal(kv.Value, []byte("hello")) || kv.LeaseID != 7 {
			t.Fatalf("%s = %+v, want the key, value and lease it wrote", name, kv)
		}
		if kv.ModRevision != 0 || kv.CreateRevision != 0 {
			t.Fatalf("%s = %+v: a state machine with no revision history assigns no revision", name, kv)
		}
		// Its version compare reads presence, so a written key's version is
		// 1: a compare-and-set on the reported version must hold.
		present := protocol.DecodedCompare{Target: protocol.CompareTargetVersion, Result: protocol.CompareResultEqual, Version: kv.Version}
		if kv.Version != 1 || !protocol.CompareHolds(present, kv.Value) {
			t.Fatalf("%s version = %d, want 1, the version its transaction compare reads for a present key", name, kv.Version)
		}
	}
	if len(*cmds) != 2 || (*cmds)[0][0] != protocol.OpMVCCPut {
		t.Fatalf("proposed %x, want two lease-attached puts", *cmds)
	}
	if *reads != 0 {
		t.Fatalf("%d revision read-backs against a state machine declared to have no revisions", *reads)
	}
}

// A service not declared WithoutRevisionHistory never guesses from a failed
// read: a state machine refusing the revision query is the caller's error.
func TestMVCCKVService_PutWithLeaseNeverInfersMissingHistory(t *testing.T) {
	host, _, _ := leasedPutHost(sm.Result{Value: 5}, nil, &fakeUnsupportedQueryTypeError{unsupported: true})
	svc := NewMVCCKVService(host, 1)
	if !svc.(RevisionHistoryReporter).KeepsRevisionHistory() {
		t.Fatal("a service not declared WithoutRevisionHistory must report revision history")
	}
	var required *MVCCBackendRequiredError
	if _, err := svc.PutWithLease(context.Background(), "k", []byte("v"), 7); !errors.As(err, &required) {
		t.Fatalf("PutWithLease = %v, want *MVCCBackendRequiredError", err)
	}
}

// On a state machine with revision history the read-back stays: callers
// get the full revision metadata of the write, exactly as before.
func TestMVCCKVService_PutWithLeaseKeepsRevisionSemantics(t *testing.T) {
	want := &KeyValue{Key: []byte("k"), Value: []byte("v"), CreateRevision: 3, ModRevision: 9, Version: 2, LeaseID: 7}
	host, _, reads := leasedPutHost(sm.Result{Value: 9}, want, nil)
	svc := NewMVCCKVService(host, 1)

	got, err := svc.PutWithLease(context.Background(), "k", []byte("v"), 7)
	if err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	if got != want || *reads != 1 {
		t.Fatalf("PutWithLease = %+v after %d reads, want the read-back record", got, *reads)
	}
	got, err = svc.PutWithLeaseAndMode(context.Background(), "k", []byte("v"), 7, writemode.Sync)
	if err != nil || got != want {
		t.Fatalf("PutWithLeaseAndMode = %+v, %v; want the read-back record", got, err)
	}
}

// Any other read-back failure is still the caller's error: only the state
// machine's refusal to serve revisions at all means "no revision history".
func TestMVCCKVService_PutWithLeaseReportsOtherReadBackFailures(t *testing.T) {
	boom := errors.New("read index not ready")
	host, _, _ := leasedPutHost(sm.Result{Value: 9}, nil, boom)
	svc := NewMVCCKVService(host, 1)
	if _, err := svc.PutWithLease(context.Background(), "k", []byte("v"), 7); err == nil {
		t.Fatal("a read-back failure was reported as success")
	}
	if _, err := svc.PutWithLeaseAndMode(context.Background(), "k", []byte("v"), 7, writemode.Sync); err == nil {
		t.Fatal("a read-back failure was reported as success")
	}
	host, _, _ = leasedPutHost(sm.Result{Value: 9}, nil, &fakeUnsupportedQueryTypeError{unsupported: false})
	if _, err := NewMVCCKVService(host, 1).PutWithLease(context.Background(), "k", []byte("v"), 7); err == nil {
		t.Fatal("an invalid-query refusal that is not 'no such query type' was reported as success")
	}
}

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

// TestRestoreErrors_MessagesIdentifyTheRefusal checks every restore error
// renders a non-empty, package-prefixed message naming what was refused.
// These strings reach operators through every transport, and a refusal an
// operator cannot interpret gets worked around rather than understood.
func TestRestoreErrors_MessagesIdentifyTheRefusal(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		contains []string
	}{
		{"nil request", &RestoreNilRequestError{}, []string{"nil"}},
		{"invalid revision", &RestoreRevisionInvalidError{Revision: -3}, []string{"-3", "greater than zero"}},
		{"future revision", &RestoreRevisionFutureError{Requested: 90, Current: 12}, []string{"90", "12"}},
		{"empty scope", &RestoreScopeEmptyError{}, []string{"exactly one", "whole keyspace"}},
		{"ambiguous scope", &RestoreScopeAmbiguousError{Prefix: "app/", KeyCount: 2}, []string{"app/", "2"}},
		{"empty key", &RestoreEmptyKeyError{Index: 4}, []string{"4"}},
		{"internal key", &RestoreInternalKeyError{Key: "__sys:roles/a"}, []string{"__sys:roles/a", "not restorable"}},
		{"internal prefix", &RestoreInternalKeyError{Prefix: "ts:"}, []string{"ts:", "not restorable"}},
		{"too large", &RestoreScopeTooLargeError{Limit: 10, Scope: "prefix app/"}, []string{"10", "app/"}},
		{"unbounded prefix", &RestoreUnboundedPrefixError{Prefix: "\xff"}, []string{"no finite upper bound"}},
		{"no change index", &RestoreChangeIndexUnavailableError{
			Err: errors.New("backend has no revision index"),
		}, []string{"revision index", "name the keys explicitly"}},
		{"apply failure", &RestoreApplyError{
			Key: "app/a", Action: RestoreActionRevert, Applied: 3, Err: errors.New("raft down"),
		}, []string{"app/a", "revert", "3", "raft down"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.err.Error()
			if !strings.HasPrefix(msg, "service: ") {
				t.Fatalf("message does not identify its origin: %q", msg)
			}
			for _, want := range tc.contains {
				if !strings.Contains(msg, want) {
					t.Fatalf("message %q does not mention %q", msg, want)
				}
			}
		})
	}
}

// TestRestoreInternalKeyError_NamesPrefixWhenNoKeyIsSet checks the message
// switches between the two scope shapes rather than rendering an empty target.
func TestRestoreInternalKeyError_NamesPrefixWhenNoKeyIsSet(t *testing.T) {
	byKey := (&RestoreInternalKeyError{Key: "ts:cpu"}).Error()
	if !strings.Contains(byKey, "key ts:cpu") {
		t.Fatalf("key form: %q", byKey)
	}
	byPrefix := (&RestoreInternalKeyError{Prefix: "ts:"}).Error()
	if !strings.Contains(byPrefix, "prefix ts:") {
		t.Fatalf("prefix form: %q", byPrefix)
	}
}

func TestRestoreApplyError_UnwrapsTheUnderlyingWriteError(t *testing.T) {
	inner := errors.New("propose rejected")
	err := error(&RestoreApplyError{Key: "app/a", Action: RestoreActionDelete, Err: inner})

	if !errors.Is(err, inner) {
		t.Fatal("errors.Is did not reach the underlying write error")
	}
	var applyErr *RestoreApplyError
	if !errors.As(err, &applyErr) || applyErr.Key != "app/a" {
		t.Fatalf("errors.As did not recover the apply error: %#v", err)
	}
}

func TestUnknownRestoreActionError_NamesTheAction(t *testing.T) {
	err := &unknownRestoreActionError{Action: RestoreAction("teleport")}
	if !strings.Contains(err.Error(), "teleport") {
		t.Fatalf("message does not name the action: %q", err.Error())
	}
}

func TestRestoreChangeIndexUnavailableError_UnwrapsBackendRefusal(t *testing.T) {
	inner := errors.New("no revision index")
	err := error(&RestoreChangeIndexUnavailableError{Err: inner})

	if !errors.Is(err, inner) {
		t.Fatal("errors.Is did not reach the backend refusal")
	}
	var unavailable *RestoreChangeIndexUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("errors.As did not recover the typed error: %#v", err)
	}
}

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

// fakeUnsupportedQueryTypeError is a minimal stand-in for
// pkg/engine.InvalidQueryError used to test translateReadError's duck-typed
// match without importing pkg/engine (which itself imports pkg/service).
type fakeUnsupportedQueryTypeError struct {
	unsupported bool
}

func (e *fakeUnsupportedQueryTypeError) Error() string {
	return "engine: invalid query: unsupported query type"
}

func (e *fakeUnsupportedQueryTypeError) UnsupportedQueryType() bool {
	return e.unsupported
}

func TestMVCCBackendRequiredError_Error(t *testing.T) {
	err := &MVCCBackendRequiredError{Err: errors.New("engine: invalid query: unsupported query type")}
	msg := err.Error()
	if !strings.Contains(msg, "raft.sm_type: mvcc") {
		t.Errorf("Error() = %q, want it to name the fix (raft.sm_type: mvcc)", msg)
	}
	if !strings.Contains(msg, "unsupported query type") {
		t.Errorf("Error() = %q, want it to include the underlying refusal", msg)
	}
}

func TestMVCCBackendRequiredError_ErrorNilUnderlying(t *testing.T) {
	err := &MVCCBackendRequiredError{}
	if err.Error() == "" {
		t.Error("Error() should not be empty even with a nil underlying error")
	}
}

func TestMVCCBackendRequiredError_Unwrap(t *testing.T) {
	inner := errors.New("sentinel")
	err := &MVCCBackendRequiredError{Err: inner}
	if got := err.Unwrap(); got != inner {
		t.Errorf("Unwrap() = %v, want %v", got, inner)
	}
}

func TestTranslateReadError_UnsupportedQueryType_MapsToMVCCBackendRequired(t *testing.T) {
	svc := &MVCCKVService{}
	src := &fakeUnsupportedQueryTypeError{unsupported: true}

	got := svc.translateReadError(src)

	var mbr *MVCCBackendRequiredError
	if !errors.As(got, &mbr) {
		t.Fatalf("translateReadError(%T) = %T, want *MVCCBackendRequiredError", src, got)
	}
	if mbr.Unwrap() != error(src) {
		t.Errorf("MVCCBackendRequiredError.Err = %v, want the original error", mbr.Unwrap())
	}
}

func TestTranslateReadError_OtherInvalidQuery_DoesNotMapToMVCCBackendRequired(t *testing.T) {
	svc := &MVCCKVService{}
	// A refusal that satisfies the interface but reports false — e.g. an
	// unknown index name — must fall through to the generic *ReadError, not
	// be reinterpreted as "wrong state machine".
	src := &fakeUnsupportedQueryTypeError{unsupported: false}

	got := svc.translateReadError(src)

	var mbr *MVCCBackendRequiredError
	if errors.As(got, &mbr) {
		t.Fatalf("translateReadError(%T) = %T, want it NOT to match *MVCCBackendRequiredError", src, got)
	}
	var re *ReadError
	if !errors.As(got, &re) {
		t.Fatalf("translateReadError(%T) = %T, want *ReadError", src, got)
	}
}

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

func nodeCompactor(h Host) NodeKeyspaceCompactor {
	return NewMVCCKVService(h, 1).(NodeKeyspaceCompactor)
}

// keepMetadata is compact, a compaction command, in the form whose kept
// entries keep their metadata.
func keepMetadata(compact []byte) []byte {
	return append([]byte{protocol.OpMVCCCompactKeep}, compact...)
}

// compactionHost is a feature-gated host whose group applies compactions, in
// the form that keeps metadata only when keeps is set.
type compactionHost struct {
	*mockHost
	keeps bool
}

func (h *compactionHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return h.keeps || f != featuregate.CompactionKeepsMetadata
}

// TestMVCCKVService_Compaction_KeepsMetadataOnceEveryReplicaCan: while a
// replica of the group may not know protocol.OpMVCCCompactKeep, a compaction
// is proposed in the form every replica applies alike, and in the form that
// keeps the metadata of kept entries from then on.
func TestMVCCKVService_Compaction_KeepsMetadataOnceEveryReplicaCan(t *testing.T) {
	prefix, node := mustEncode(protocol.EncodeMVCCCompactPrefix([]byte("acme/app/"), 5)), mustEncode(protocol.EncodeMVCCCompactNode(6))
	for _, tc := range []struct {
		keeps bool
		want  [][]byte
	}{
		{false, [][]byte{prefix, node}},
		{true, [][]byte{keepMetadata(prefix), keepMetadata(node)}},
	} {
		inner, cmds := recordingHost(sm.Result{})
		host := &compactionHost{mockHost: inner, keeps: tc.keeps}
		if err := NewMVCCKVService(host, 1).(PrefixCompactor).CompactPrefix(context.Background(), "acme/app/", 5); err != nil {
			t.Fatalf("CompactPrefix: %v", err)
		}
		if err := nodeCompactor(host).CompactNodeKeyspace(context.Background(), 6); err != nil {
			t.Fatalf("CompactNodeKeyspace: %v", err)
		}
		if !slices.EqualFunc(*cmds, tc.want, bytes.Equal) {
			t.Errorf("every replica keeps metadata: %t; proposed %v, want %v", tc.keeps, *cmds, tc.want)
		}
	}
}

func TestMVCCKVService_CompactNodeKeyspace_Proposes(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	if err := nodeCompactor(host).CompactNodeKeyspace(context.Background(), 12); err != nil {
		t.Fatalf("CompactNodeKeyspace: %v", err)
	}
	want := keepMetadata(mustEncode(protocol.EncodeMVCCCompactNode(12)))
	if len(*cmds) != 1 || !bytes.Equal((*cmds)[0], want) {
		t.Fatalf("proposed %v, want %v", *cmds, want)
	}
}

func TestMVCCKVService_CompactNodeKeyspace_Refusals(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	var invalid *CompactRevisionInvalidError
	if err := nodeCompactor(host).CompactNodeKeyspace(context.Background(), 0); !errors.As(err, &invalid) {
		t.Fatalf("revision 0 = %v", err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("an invalid revision was proposed: %v", *cmds)
	}

	inner, gatedCmds := recordingHost(sm.Result{})
	gated := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: false}}
	var gate *feature.NotActiveError
	if err := nodeCompactor(gated).CompactNodeKeyspace(context.Background(), 5); !errors.As(err, &gate) || gate.Feature != featuregate.NodeCompaction {
		t.Fatalf("before the gate = %v", err)
	}
	if len(*gatedCmds) != 0 {
		t.Fatalf("proposed before the gate opened: %v", *gatedCmds)
	}

	compacted, _ := recordingHost(sm.Result{Data: protocol.EncodeCompactRefusal(protocol.CompactRefusalCompacted, 5, 9)})
	var already *RevisionCompactedError
	if err := nodeCompactor(compacted).CompactNodeKeyspace(context.Background(), 5); !errors.As(err, &already) || already.Compacted != 9 {
		t.Fatalf("already compacted = %v", err)
	}
}
