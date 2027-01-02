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

package backend

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

func TestClusterOperationError_Message(t *testing.T) {
	err := &ClusterOperationError{Op: "AddNode"}
	const want = "backend: cluster operation not supported: AddNode: requires mode: raft"
	if got := err.Error(); got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

func TestUnsupportedOperationError_Message(t *testing.T) {
	err := &UnsupportedOperationError{Op: 0xff}
	if !strings.Contains(err.Error(), "0xff") {
		t.Fatalf("expected error to contain hex op code, got %q", err.Error())
	}
}

func TestBackendClosedError_Message(t *testing.T) {
	err := &BackendClosedError{}
	if !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected error to contain 'closed', got %q", err.Error())
	}
}

// Closing a LocalBackend closes the state machine and with it the store, so
// its refusal reports the same fact as the storage engine's own. A caller must
// match ONE sentinel, not one per layer that can lose a shutdown race
// (go-qrdb#371).
func TestBackendClosedError_MatchesTheStorageSentinel(t *testing.T) {
	err := error(&BackendClosedError{})
	if !errors.Is(err, storage.ErrStorageClosed) {
		t.Fatal("errors.Is(&BackendClosedError{}, storage.ErrStorageClosed) = false, want true")
	}
	if !storage.IsClosed(err) {
		t.Fatal("storage.IsClosed(&BackendClosedError{}) = false, want true")
	}
}

// The sentinel must survive a wrapper, since a caller receives this error
// through the service and transport layers rather than bare.
func TestBackendClosedError_MatchesThroughAWrapper(t *testing.T) {
	err := &storage.OpError{Op: "propose", Err: &BackendClosedError{}}
	if !errors.Is(err, storage.ErrStorageClosed) {
		t.Fatal("a wrapped BackendClosedError did not match storage.ErrStorageClosed")
	}
	if errors.Is(err, storage.ErrKeyNotFound) {
		t.Fatal("a BackendClosedError matched ErrKeyNotFound; the sentinels are not distinct")
	}
}

func TestLookupTypeError_Message(t *testing.T) {
	err := &LookupTypeError{Type: "int"}
	if !strings.Contains(err.Error(), "int") {
		t.Fatalf("expected error to contain type name, got %q", err.Error())
	}
}

func TestUndecodableCommandError(t *testing.T) {
	inner := errors.New("short")
	err := &UndecodableCommandError{Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("UndecodableCommandError must unwrap to the decode error")
	}
	if err.Error() == "" {
		t.Fatal("UndecodableCommandError must describe itself")
	}
}
