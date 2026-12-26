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

// White-box (package backupsink, not backupsink_test) so these tests can
// swap marshalJSON -- an unexported indirection -- to force Write's
// otherwise-unreachable encode-failure branches.
package backupsink

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// swapMarshalJSON installs fn as marshalJSON for the duration of the
// calling test, restoring the real encoding/json.Marshal on cleanup.
func swapMarshalJSON(t *testing.T, fn func(any) ([]byte, error)) {
	t.Helper()
	prev := marshalJSON
	marshalJSON = fn
	t.Cleanup(func() { marshalJSON = prev })
}

func newMemStoreForTest(t *testing.T) *Sink {
	t.Helper()
	store, err := objstore.New("memory", map[string]string{})
	if err != nil {
		t.Fatalf("objstore.New: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return New(store)
}

// TestSink_Write_InfoEncodeFailureReturnsEncodeError forces the
// info-marshal branch (otherwise unreachable against the real encoder:
// every service.BackupInfo field marshals successfully) and proves it
// surfaces as *EncodeError.
func TestSink_Write_InfoEncodeFailureReturnsEncodeError(t *testing.T) {
	sink := newMemStoreForTest(t)
	boom := errors.New("boom")
	swapMarshalJSON(t, func(v any) ([]byte, error) {
		if _, ok := v.(service.BackupInfo); ok {
			return nil, boom
		}
		return json.Marshal(v)
	})

	err := sink.Write(context.Background(), service.BackupInfo{ID: "fails-info"}, map[uint64][]byte{1: []byte("x")}, nil)
	var encErr *EncodeError
	if !errors.As(err, &encErr) {
		t.Fatalf("Write err = %T, want *EncodeError", err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Write err = %v, want it to wrap the forced marshal failure", err)
	}
}

// TestSink_Write_EnvelopeEncodeFailureReturnsEncodeError forces the
// envelope-marshal branch the same way, and proves the already-written
// shard payload is rolled back (best-effort) rather than left orphaned.
func TestSink_Write_EnvelopeEncodeFailureReturnsEncodeError(t *testing.T) {
	sink := newMemStoreForTest(t)
	boom := errors.New("boom")
	swapMarshalJSON(t, func(v any) ([]byte, error) {
		if _, ok := v.(*service.BackupEnvelope); ok {
			return nil, boom
		}
		return json.Marshal(v)
	})

	info := service.BackupInfo{ID: "fails-envelope", Encryption: service.EncryptionAES256}
	envelope := &service.BackupEnvelope{ProviderID: "software"}
	err := sink.Write(context.Background(), info, map[uint64][]byte{1: []byte("x")}, envelope)
	var encErr *EncodeError
	if !errors.As(err, &encErr) {
		t.Fatalf("Write err = %T, want *EncodeError", err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Write err = %v, want it to wrap the forced marshal failure", err)
	}

	// The shard payload Write already persisted before the envelope
	// marshal failed must be rolled back -- a subsequent ReadShards must
	// not find an orphaned payload for a backup that was never listed.
	if _, err := sink.ReadShards(context.Background(), info.ID); err == nil {
		t.Fatal("ReadShards succeeded for a backup whose Write failed; the orphaned payload was not rolled back")
	}
}
