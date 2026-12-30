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

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// newDiscardLogger returns a slog.Logger that discards all output.
func newDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// mockEntityRegisterer satisfies kvstore.EntityRegisterer for unit tests.
type mockEntityRegisterer struct {
	registerFn func(entityType string, indexes []kvstore.EntityIndex) error
}

func (m *mockEntityRegisterer) RegisterEntityType(entityType string, indexes []kvstore.EntityIndex) error {
	if m.registerFn != nil {
		return m.registerFn(entityType, indexes)
	}
	return nil
}

func TestKVServiceAdapter_RegisterEntityIndexes_WithRegisterer(t *testing.T) {
	var capturedType string
	var capturedIndexes []kvstore.EntityIndex

	registerer := &mockEntityRegisterer{
		registerFn: func(entityType string, indexes []kvstore.EntityIndex) error {
			capturedType = entityType
			capturedIndexes = indexes
			return nil
		},
	}
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, registerer, noopLookup)

	indexes := []kvstore.EntityIndex{
		{FieldName: "Email", JSONFieldName: "email"},
	}
	err := adapter.RegisterEntityIndexes("user", indexes)
	require.NoError(t, err)
	assert.Equal(t, "user", capturedType)
	assert.Equal(t, indexes, capturedIndexes)
}

// TestKVServiceAdapter_RegisterEntityIndexes_NilRegisterer pins the typed
// refusal. The KVStore contract forbids a nil error with an empty result
// here, because it is indistinguishable from a maintained index with no
// matches: a DAO over this adapter would report "no records" for a lookup it
// never performed.
func TestKVServiceAdapter_RegisterEntityIndexes_NilRegisterer(t *testing.T) {
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, nil, nil)

	err := adapter.RegisterEntityIndexes("user", []kvstore.EntityIndex{{FieldName: "Email", JSONFieldName: "email"}})
	require.ErrorIs(t, err, kvstore.ErrIndexUnsupported,
		"with no registerer this adapter maintains no indexes and must say so")
}

func TestKVServiceAdapter_RegisterEntityIndexes_RegistrarError(t *testing.T) {
	sentinel := errors.New("duplicate index")
	registerer := &mockEntityRegisterer{
		registerFn: func(_ string, _ []kvstore.EntityIndex) error {
			return sentinel
		},
	}
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, registerer, noopLookup)

	err := adapter.RegisterEntityIndexes("user", nil)
	require.Error(t, err)
	assert.True(t, errors.Is(err, sentinel))
}

// TestKVServiceAdapter_QueryIndex_NilLookup pins the typed refusal. The
// KVStore contract forbids a nil error with an empty result here, because it
// is indistinguishable from a maintained index with no matches: a DAO over
// this adapter would report "no records" for a lookup it never performed.
func TestKVServiceAdapter_QueryIndex_NilLookup(t *testing.T) {
	adapter := newKVServiceAdapter(&mockKVServicer{}, nil, nil)

	got, err := adapter.QueryIndex(context.Background(), "user.Email", []byte("a@example.com"))
	require.ErrorIs(t, err, kvstore.ErrIndexUnsupported)
	require.Nil(t, got, "a refused query carries no results")
}

func TestKVServiceAdapter_QueryIndex_WithLookup(t *testing.T) {
	expectedKeys := [][]byte{[]byte("user/1"), []byte("user/2")}
	lookup := kvstore.LookupFunc(func(_ context.Context, req interface{}) (interface{}, error) {
		qr, ok := req.(index.IndexQueryRequest)
		require.True(t, ok)
		assert.Equal(t, "email", qr.IndexName)
		assert.Equal(t, []byte("alice@example.com"), qr.Value)
		return expectedKeys, nil
	})
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, nil, lookup)

	result, err := adapter.QueryIndex(context.Background(), "email", []byte("alice@example.com"))
	require.NoError(t, err)
	assert.Equal(t, expectedKeys, result)
}

func TestKVServiceAdapter_QueryIndex_LookupError(t *testing.T) {
	sentinel := errors.New("index not found")
	lookup := kvstore.LookupFunc(func(_ context.Context, _ interface{}) (interface{}, error) {
		return nil, sentinel
	})
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, nil, lookup)

	result, err := adapter.QueryIndex(context.Background(), "email", []byte("x"))
	require.Error(t, err)
	assert.True(t, errors.Is(err, sentinel))
	assert.Nil(t, result)
}

func TestKVServiceAdapter_QueryIndex_UnexpectedResultType(t *testing.T) {
	// Return wrong type to trigger the IndexQueryError branch.
	lookup := kvstore.LookupFunc(func(_ context.Context, _ interface{}) (interface{}, error) {
		return "not-a-slice-of-byte-slices", nil
	})
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, nil, lookup)

	result, err := adapter.QueryIndex(context.Background(), "myindex", []byte("val"))
	require.Error(t, err)
	var qErr *kvstore.IndexQueryError
	require.True(t, errors.As(err, &qErr))
	assert.Equal(t, "myindex", qErr.IndexName)
	assert.Nil(t, result)
}

// TestKVServiceAdapter_ScanIndex_NilLookup pins the typed refusal. The
// KVStore contract forbids a nil error with an empty result here, because it
// is indistinguishable from a maintained index with no matches: a DAO over
// this adapter would report "no records" for a lookup it never performed.
func TestKVServiceAdapter_ScanIndex_NilLookup(t *testing.T) {
	adapter := newKVServiceAdapter(&mockKVServicer{}, nil, nil)

	got, err := adapter.ScanIndex(context.Background(), "user.Email", []byte("a"), []byte("z"))
	require.ErrorIs(t, err, kvstore.ErrIndexUnsupported)
	require.Nil(t, got, "a refused scan carries no results")
}

func TestKVServiceAdapter_ScanIndex_WithLookup(t *testing.T) {
	expected := map[string][][]byte{
		"20": {[]byte("user/1")},
		"30": {[]byte("user/2")},
	}
	lookup := kvstore.LookupFunc(func(_ context.Context, req interface{}) (interface{}, error) {
		sr, ok := req.(index.IndexScanRequest)
		require.True(t, ok)
		assert.Equal(t, "age", sr.IndexName)
		assert.Equal(t, []byte("18"), sr.Start)
		assert.Equal(t, []byte("65"), sr.End)
		return expected, nil
	})
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, nil, lookup)

	result, err := adapter.ScanIndex(context.Background(), "age", []byte("18"), []byte("65"))
	require.NoError(t, err)
	assert.Equal(t, expected, result)
}

func TestKVServiceAdapter_ScanIndex_LookupError(t *testing.T) {
	sentinel := errors.New("scan failed")
	lookup := kvstore.LookupFunc(func(_ context.Context, _ interface{}) (interface{}, error) {
		return nil, sentinel
	})
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, nil, lookup)

	result, err := adapter.ScanIndex(context.Background(), "age", []byte("0"), []byte("100"))
	require.Error(t, err)
	assert.True(t, errors.Is(err, sentinel))
	assert.Nil(t, result)
}

func TestKVServiceAdapter_ScanIndex_UnexpectedResultType(t *testing.T) {
	// Return wrong type to trigger the IndexScanError branch.
	lookup := kvstore.LookupFunc(func(_ context.Context, _ interface{}) (interface{}, error) {
		return 42, nil
	})
	mock := &mockKVServicer{}
	adapter := newKVServiceAdapter(mock, nil, lookup)

	result, err := adapter.ScanIndex(context.Background(), "age", []byte("0"), []byte("100"))
	require.Error(t, err)
	var sErr *kvstore.IndexScanError
	require.True(t, errors.As(err, &sErr))
	assert.Equal(t, "age", sErr.IndexName)
	assert.Nil(t, result)
}

// noopLookup is a lookup that answers nothing. Its presence, not its answers,
// is what RegisterEntityIndexes requires: an adapter with a registerer but NO
// lookup can create indexes it could never read, so it refuses registration
// rather than reporting a capability it does not have.
func noopLookup(_ context.Context, _ interface{}) (interface{}, error) {
	return nil, nil
}

// TestKVServiceAdapter_RegisterEntityIndexes_RefusesCompound verifies that a
// compound definition is refused. QueryCompoundIndex and ScanCompoundIndex
// on this adapter refuse unconditionally — it exposes no compound operations
// at all — so forwarding a compound definition to the registerer and
// returning nil would tell the caller a compound index exists that it can
// never query. Registration success has to be an accurate capability
// statement or it is worse than no answer.
func TestKVServiceAdapter_RegisterEntityIndexes_RefusesCompound(t *testing.T) {
	var forwarded int
	registerer := &mockEntityRegisterer{
		registerFn: func(_ string, _ []kvstore.EntityIndex) error {
			forwarded++
			return nil
		},
	}
	adapter := newKVServiceAdapter(&mockKVServicer{}, registerer, noopLookup)

	err := adapter.RegisterEntityIndexes("member", []kvstore.EntityIndex{{
		FieldNames:     []string{"Team", "Name"},
		JSONFieldNames: []string{"team", "name"},
	}})
	if !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("RegisterEntityIndexes = %v; want kvstore.ErrIndexUnsupported", err)
	}
	if forwarded != 0 {
		t.Error("a refused definition must not reach the registerer")
	}
}

// TestKVServiceAdapter_RegisterEntityIndexes_RefusesWithoutLookup covers the
// other half: a registerer with NO lookup can create indexes it can never read,
// because both query methods refuse when lookup is nil. Reporting successful
// registration there is a false capability statement.
func TestKVServiceAdapter_RegisterEntityIndexes_RefusesWithoutLookup(t *testing.T) {
	var forwarded int
	registerer := &mockEntityRegisterer{
		registerFn: func(_ string, _ []kvstore.EntityIndex) error {
			forwarded++
			return nil
		},
	}
	adapter := newKVServiceAdapter(&mockKVServicer{}, registerer, nil)

	err := adapter.RegisterEntityIndexes("member", []kvstore.EntityIndex{
		{FieldName: "Team", JSONFieldName: "team"},
	})
	if !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("RegisterEntityIndexes = %v; want kvstore.ErrIndexUnsupported", err)
	}
	if forwarded != 0 {
		t.Error("a refused registration must not reach the registerer")
	}
}

func TestKVServiceAdapter_Exists_Found(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, key string) ([]byte, error) {
			if key == "existing" {
				return []byte("value"), nil
			}
			return nil, &service.KeyNotFoundError{Key: key}
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "existing")
	require.NoError(t, err)
	assert.True(t, exists)
}

func TestKVServiceAdapter_Exists_NotFound(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, &service.KeyNotFoundError{Key: "missing"}
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "missing")
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestKVServiceAdapter_Exists_NilDataMeansAbsent(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, nil
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "nil-key")
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestKVServiceAdapter_Exists_KeyFound(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, key string) ([]byte, error) {
			if key == "existing-key" {
				return []byte("value"), nil
			}
			return nil, &service.KeyNotFoundError{Key: key}
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "existing-key")
	require.NoError(t, err)
	assert.True(t, exists)
}

func TestKVServiceAdapter_Exists_KeyNotFound(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, &service.KeyNotFoundError{Key: "missing-key"}
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "missing-key")
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestKVServiceAdapter_Exists_NilData(t *testing.T) {
	// Get returns nil, nil - key exists but data is nil.
	mock := &mockKVServicer{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, nil
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "nil-val-key")
	require.NoError(t, err)
	// nil data means the key doesn't exist per the Exists contract.
	assert.False(t, exists)
}

func TestKVServiceAdapter_Exists_ServiceError(t *testing.T) {
	sentinel := errors.New("storage unavailable")
	mock := &mockKVServicer{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, sentinel
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "key")
	require.Error(t, err)
	assert.True(t, errors.Is(err, sentinel))
	assert.False(t, exists)
}

func TestKVServiceAdapter_GetStale_DelegatesToGet(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, key string) ([]byte, error) {
			if key == "stale-key" {
				return []byte("stale-value"), nil
			}
			return nil, &service.KeyNotFoundError{Key: key}
		},
	}

	val, err := mock.GetStale(context.Background(), "stale-key")
	require.NoError(t, err)
	assert.Equal(t, []byte("stale-value"), val)
}

func TestKVServiceAdapter_ListStale_DelegatesToList(t *testing.T) {
	mock := &mockKVServicer{
		listFn: func(_ context.Context, prefix string) ([]string, error) {
			return []string{prefix + "a", prefix + "b"}, nil
		},
	}

	keys, err := mock.ListStale(context.Background(), "ns/")
	require.NoError(t, err)
	assert.Equal(t, []string{"ns/a", "ns/b"}, keys)
}

func TestKVServiceAdapter_ScanStale_DelegatesToScan(t *testing.T) {
	mock := &mockKVServicer{
		scanFn: func(_ context.Context, prefix string) (map[string][]byte, error) {
			return map[string][]byte{prefix + "x": []byte("v")}, nil
		},
	}

	result, err := mock.ScanStale(context.Background(), "p/")
	require.NoError(t, err)
	assert.Equal(t, []byte("v"), result["p/x"])
}
