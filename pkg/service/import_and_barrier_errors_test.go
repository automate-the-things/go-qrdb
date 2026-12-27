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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package service

import (
	"errors"
	"testing"
)

func TestImportInvalidFormatError_Message(t *testing.T) {
	err := &ImportInvalidFormatError{Format: "parquet"}
	want := "service: invalid import format: parquet (expected csv, json, yaml, ndjson, archive, or auto)"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestImportInvalidFormatError_ErrorsAs(t *testing.T) {
	var err error = &ImportInvalidFormatError{Format: "xml"}
	var target *ImportInvalidFormatError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *ImportInvalidFormatError")
	}
	if target.Format != "xml" {
		t.Fatalf("expected Format 'xml', got %q", target.Format)
	}
}

func TestImportMissingKeyFieldError_Message(t *testing.T) {
	err := &ImportMissingKeyFieldError{}
	want := "service: import keyField is required"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestImportInvalidValueModeError_Message(t *testing.T) {
	err := &ImportInvalidValueModeError{Mode: "column"}
	want := "service: invalid import valueMode: column (expected field or row)"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestImportInvalidValueModeError_ErrorsAs(t *testing.T) {
	var err error = &ImportInvalidValueModeError{Mode: "col"}
	var target *ImportInvalidValueModeError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *ImportInvalidValueModeError")
	}
	if target.Mode != "col" {
		t.Fatalf("expected Mode 'col', got %q", target.Mode)
	}
}

func TestImportMissingValueFieldError_Message(t *testing.T) {
	err := &ImportMissingValueFieldError{}
	want := "service: import valueField is required when valueMode is 'field'"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestImportParseError_Message(t *testing.T) {
	inner := errors.New("unexpected EOF")
	err := &ImportParseError{Err: inner}
	want := "service: import parse failed: unexpected EOF"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestImportParseError_Unwrap(t *testing.T) {
	inner := errors.New("parse issue")
	err := &ImportParseError{Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("expected errors.Is to find inner via Unwrap")
	}
}

func TestImportTransactionAbortedError_Message(t *testing.T) {
	err := &ImportTransactionAbortedError{Row: 5, Key: "k5", Message: "key not found"}
	want := "service: import aborted at row 5 (key=k5): key not found"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestImportTransactionAbortedError_ErrorsAs(t *testing.T) {
	var err error = &ImportTransactionAbortedError{Row: 2, Key: "k", Message: "msg"}
	var target *ImportTransactionAbortedError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *ImportTransactionAbortedError")
	}
	if target.Row != 2 {
		t.Fatalf("expected Row=2, got %d", target.Row)
	}
}

func TestImportArchiveError_Message(t *testing.T) {
	inner := errors.New("zip: not a valid zip file")
	err := &ImportArchiveError{Err: inner}
	want := "service: import archive extraction failed: zip: not a valid zip file"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestImportArchiveError_Unwrap(t *testing.T) {
	inner := errors.New("corrupt archive")
	err := &ImportArchiveError{Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("expected errors.Is to find inner via Unwrap")
	}
}

func TestBarrierManagerNotConfiguredError_Message(t *testing.T) {
	err := &BarrierManagerNotConfiguredError{}
	want := "service: database barrier manager not configured"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestBarrierManagerNotConfiguredError_ErrorsAs(t *testing.T) {
	var err error = &BarrierManagerNotConfiguredError{}
	var target *BarrierManagerNotConfiguredError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *BarrierManagerNotConfiguredError")
	}
}
