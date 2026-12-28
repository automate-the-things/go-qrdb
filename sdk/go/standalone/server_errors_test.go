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

package standalone

import (
	"errors"
	"strings"
	"testing"
)

func TestServerErrors_StorageCreateError(t *testing.T) {
	wrapped := errors.New("underlying")
	e := &StorageCreateError{Backend: "memory", Err: wrapped}
	if !strings.Contains(e.Error(), "memory") {
		t.Fatalf("Error() = %q", e.Error())
	}
	if !errors.Is(e, wrapped) {
		t.Fatal("Unwrap should match underlying")
	}
}

func TestServerErrors_EngineCreateError(t *testing.T) {
	wrapped := errors.New("engine boom")
	e := &EngineCreateError{Engine: "pebble", Err: wrapped}
	if !strings.Contains(e.Error(), "pebble") {
		t.Fatalf("Error() = %q", e.Error())
	}
	if !errors.Is(e, wrapped) {
		t.Fatal("Unwrap")
	}
}

func TestServerErrors_BarrierCreateError(t *testing.T) {
	wrapped := errors.New("barrier boom")
	e := &BarrierCreateError{Err: wrapped}
	if !strings.Contains(e.Error(), "barrier") {
		t.Fatalf("Error() = %q", e.Error())
	}
	if !errors.Is(e, wrapped) {
		t.Fatal("Unwrap")
	}
}

func TestServerErrors_ServerTransportCreateError(t *testing.T) {
	wrapped := errors.New("transport boom")
	e := &ServerTransportCreateError{Err: wrapped}
	if !strings.Contains(e.Error(), "transport") {
		t.Fatalf("Error() = %q", e.Error())
	}
	if !errors.Is(e, wrapped) {
		t.Fatal("Unwrap")
	}
}

func TestServerErrors_ServerClientCreateError(t *testing.T) {
	wrapped := errors.New("client boom")
	e := &ServerClientCreateError{Err: wrapped}
	if !strings.Contains(e.Error(), "client") {
		t.Fatalf("Error() = %q", e.Error())
	}
	if !errors.Is(e, wrapped) {
		t.Fatal("Unwrap")
	}
}

func TestServerErrors_ShutdownError(t *testing.T) {
	wrapped := errors.New("shutdown boom")
	e := &ShutdownError{Err: wrapped}
	if !strings.Contains(e.Error(), "shutdown") {
		t.Fatalf("Error() = %q", e.Error())
	}
	if !errors.Is(e, wrapped) {
		t.Fatal("Unwrap")
	}
}

func TestServerErrors_SealSentinelError(t *testing.T) {
	wrapped := errors.New("sentinel boom")
	e := &SealSentinelError{Err: wrapped}
	if !strings.Contains(e.Error(), "sentinel") {
		t.Fatalf("Error() = %q", e.Error())
	}
	if !errors.Is(e, wrapped) {
		t.Fatal("Unwrap")
	}
}
