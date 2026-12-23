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

package kvstore

import (
	"errors"
	"io"
	"testing"
)

// ---------------------------------------------------------------------------
// SealedError
// ---------------------------------------------------------------------------

func TestSealedError_Message(t *testing.T) {
	err := &SealedError{}
	want := "kv store is sealed"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

// ---------------------------------------------------------------------------
// PutError
// ---------------------------------------------------------------------------

func TestPutError_Message(t *testing.T) {
	err := &PutError{Key: "mykey", Err: io.ErrShortWrite}
	want := "kvstore put mykey: short write"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestPutError_Unwrap(t *testing.T) {
	inner := io.ErrClosedPipe
	err := &PutError{Key: "k", Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("Unwrap should allow errors.Is to match the inner error")
	}

	var target *PutError
	if !errors.As(err, &target) {
		t.Fatal("errors.As should match *PutError")
	}
	if target.Key != "k" {
		t.Fatalf("Key: got %q, want %q", target.Key, "k")
	}
}

// ---------------------------------------------------------------------------
// GetError
// ---------------------------------------------------------------------------

func TestGetError_Message(t *testing.T) {
	err := &GetError{Key: "fetch-key", Err: io.EOF}
	want := "kvstore get fetch-key: EOF"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestGetError_Unwrap(t *testing.T) {
	inner := io.ErrNoProgress
	err := &GetError{Key: "k", Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("Unwrap should allow errors.Is to match the inner error")
	}

	var target *GetError
	if !errors.As(err, &target) {
		t.Fatal("errors.As should match *GetError")
	}
	if target.Key != "k" {
		t.Fatalf("Key: got %q, want %q", target.Key, "k")
	}
}

// ---------------------------------------------------------------------------
// DeleteError
// ---------------------------------------------------------------------------

func TestDeleteError_Message(t *testing.T) {
	err := &DeleteError{Key: "del-key", Err: io.ErrShortBuffer}
	want := "kvstore delete del-key: short buffer"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestDeleteError_Unwrap(t *testing.T) {
	inner := io.ErrClosedPipe
	err := &DeleteError{Key: "k", Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("Unwrap should allow errors.Is to match the inner error")
	}

	var target *DeleteError
	if !errors.As(err, &target) {
		t.Fatal("errors.As should match *DeleteError")
	}
	if target.Key != "k" {
		t.Fatalf("Key: got %q, want %q", target.Key, "k")
	}
}

// ---------------------------------------------------------------------------
// ScanError
// ---------------------------------------------------------------------------

func TestScanError_Message(t *testing.T) {
	err := &ScanError{Prefix: "prefix/", Err: io.ErrUnexpectedEOF}
	want := "kvstore scan prefix/: unexpected EOF"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestScanError_Unwrap(t *testing.T) {
	inner := io.ErrShortWrite
	err := &ScanError{Prefix: "p", Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("Unwrap should allow errors.Is to match the inner error")
	}

	var target *ScanError
	if !errors.As(err, &target) {
		t.Fatal("errors.As should match *ScanError")
	}
	if target.Prefix != "p" {
		t.Fatalf("Prefix: got %q, want %q", target.Prefix, "p")
	}
}

// ---------------------------------------------------------------------------
// ListError
// ---------------------------------------------------------------------------

func TestListError_Message(t *testing.T) {
	err := &ListError{Prefix: "list/", Err: io.ErrClosedPipe}
	want := "kvstore list list/: io: read/write on closed pipe"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestListError_Unwrap(t *testing.T) {
	inner := io.ErrNoProgress
	err := &ListError{Prefix: "l", Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("Unwrap should allow errors.Is to match the inner error")
	}

	var target *ListError
	if !errors.As(err, &target) {
		t.Fatal("errors.As should match *ListError")
	}
	if target.Prefix != "l" {
		t.Fatalf("Prefix: got %q, want %q", target.Prefix, "l")
	}
}

// ---------------------------------------------------------------------------
// ExistsError
// ---------------------------------------------------------------------------

func TestExistsError_Message(t *testing.T) {
	err := &ExistsError{Key: "check-key", Err: io.ErrClosedPipe}
	want := "kvstore exists check-key: io: read/write on closed pipe"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestExistsError_Unwrap(t *testing.T) {
	inner := io.ErrNoProgress
	err := &ExistsError{Key: "k", Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("Unwrap should allow errors.Is to match the inner error")
	}

	var target *ExistsError
	if !errors.As(err, &target) {
		t.Fatal("errors.As should match *ExistsError")
	}
	if target.Key != "k" {
		t.Fatalf("Key: got %q, want %q", target.Key, "k")
	}
}
