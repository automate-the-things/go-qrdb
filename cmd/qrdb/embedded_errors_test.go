//go:build !integration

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

package main

import (
	"errors"
	"testing"
)

// ---------------------------------------------------------------------------
// EmbeddedBarrierError
// ---------------------------------------------------------------------------

func TestEmbeddedBarrierError_Error(t *testing.T) {
	inner := errors.New("init failed")
	e := &EmbeddedBarrierError{Step: "initialize", Err: inner}
	want := "embedded: barrier initialize failed: init failed"
	if got := e.Error(); got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}
}

func TestEmbeddedBarrierError_Error_DifferentStep(t *testing.T) {
	inner := errors.New("unseal error")
	e := &EmbeddedBarrierError{Step: "unseal", Err: inner}
	want := "embedded: barrier unseal failed: unseal error"
	if got := e.Error(); got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}
}

func TestEmbeddedBarrierError_Unwrap(t *testing.T) {
	inner := errors.New("root cause")
	e := &EmbeddedBarrierError{Step: "rekey", Err: inner}
	if unwrapped := e.Unwrap(); unwrapped != inner {
		t.Fatalf("Unwrap: expected %v, got %v", inner, unwrapped)
	}
}

func TestEmbeddedBarrierError_ErrorsIs(t *testing.T) {
	sentinel := errors.New("sentinel-err")
	e := &EmbeddedBarrierError{Step: "rotate", Err: sentinel}
	if !errors.Is(e, sentinel) {
		t.Fatal("errors.Is should match sentinel via Unwrap")
	}
}

func TestEmbeddedBarrierError_ErrorsAs(t *testing.T) {
	inner := errors.New("failure")
	e := &EmbeddedBarrierError{Step: "seal", Err: inner}
	var target *EmbeddedBarrierError
	if !errors.As(e, &target) {
		t.Fatal("errors.As should match EmbeddedBarrierError")
	}
	if target.Step != "seal" {
		t.Errorf("expected Step %q, got %q", "seal", target.Step)
	}
}
