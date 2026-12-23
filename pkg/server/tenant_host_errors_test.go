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

package server

import (
	"errors"
	"testing"
)

func TestTenantHostError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("disk full")
	e := &TenantHostError{TenantID: "acme", Op: "build", Err: inner}

	const want = "server: tenant host build for tenant acme: disk full"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}

	// Unwrap exposes the cause for errors.Is/As.
	if !errors.Is(e, inner) {
		t.Errorf("errors.Is(e, inner) = false, want true")
	}
	if e.Unwrap() != inner {
		t.Errorf("Unwrap() = %v, want %v", e.Unwrap(), inner)
	}
}

func TestVolumeReattachError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("boom")
	e := &VolumeReattachError{TenantID: "acme", Err: inner}
	const want = "server: re-attach volume tenant acme: boom"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if e.Unwrap() != inner {
		t.Error("Unwrap did not return the wrapped error")
	}
}

func TestRaftReattachError_WithDatabase(t *testing.T) {
	inner := errors.New("boom")
	e := &RaftReattachError{TenantID: "acme", Database: "app", Err: inner}
	const want = "server: re-attach raft tenant acme/app: boom"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if e.Unwrap() != inner {
		t.Error("Unwrap did not return the wrapped error")
	}
}

func TestRaftReattachError_WithoutDatabase(t *testing.T) {
	inner := errors.New("boom")
	e := &RaftReattachError{TenantID: "acme", Err: inner}
	const want = "server: re-attach raft tenant acme: boom"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestTenantHostSentinelErrors(t *testing.T) {
	// The package-level sentinels carry stable, distinct messages.
	cases := []struct {
		err  error
		want string
	}{
		{ErrTenantHostUnavailable, "server: tenant host registry not configured"},
		{ErrTenantDataRootUnset, "server: tenant data root is unset"},
		{ErrTenantShardNoLeader, "server: tenant shard did not elect a leader"},
	}
	for _, c := range cases {
		if c.err.Error() != c.want {
			t.Errorf("sentinel = %q, want %q", c.err.Error(), c.want)
		}
	}
}
