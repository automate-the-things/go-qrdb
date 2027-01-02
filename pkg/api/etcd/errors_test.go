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

//go:build qrdb_etcd && !integration

package etcd

import (
	"errors"
	"fmt"
	"testing"
)

func TestStartError(t *testing.T) {
	inner := fmt.Errorf("connection refused")

	t.Run("Error", func(t *testing.T) {
		e := &StartError{Addr: "127.0.0.1:2379", Err: inner}
		want := "etcd: failed to start server on 127.0.0.1:2379: connection refused"
		if got := e.Error(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	t.Run("Unwrap", func(t *testing.T) {
		e := &StartError{Addr: "0.0.0.0:2379", Err: inner}
		if got := errors.Unwrap(e); got != inner {
			t.Errorf("Unwrap() = %v, want %v", got, inner)
		}
	})

	t.Run("ErrorsAs", func(t *testing.T) {
		e := &StartError{Addr: "[::]:2379", Err: inner}
		wrapped := fmt.Errorf("wrapper: %w", e)
		var target *StartError
		if !errors.As(wrapped, &target) {
			t.Fatal("errors.As failed to find *StartError in chain")
		}
		if target.Addr != "[::]:2379" {
			t.Errorf("Addr = %q, want %q", target.Addr, "[::]:2379")
		}
	})

	t.Run("ErrorsIs", func(t *testing.T) {
		e := &StartError{Addr: "localhost:2379", Err: inner}
		if !errors.Is(e, inner) {
			t.Error("errors.Is should find inner error through Unwrap")
		}
	})
}

func TestInvalidRequestError(t *testing.T) {
	t.Run("Error", func(t *testing.T) {
		e := &InvalidRequestError{Detail: "missing key"}
		want := "etcd: invalid request: missing key"
		if got := e.Error(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	t.Run("EmptyDetail", func(t *testing.T) {
		e := &InvalidRequestError{Detail: ""}
		want := "etcd: invalid request: "
		if got := e.Error(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	t.Run("ErrorsAs", func(t *testing.T) {
		e := &InvalidRequestError{Detail: "bad range"}
		wrapped := fmt.Errorf("rpc: %w", e)
		var target *InvalidRequestError
		if !errors.As(wrapped, &target) {
			t.Fatal("errors.As failed to find *InvalidRequestError in chain")
		}
		if target.Detail != "bad range" {
			t.Errorf("Detail = %q, want %q", target.Detail, "bad range")
		}
	})
}
