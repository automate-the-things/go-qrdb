//go:build qrdb_embedded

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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/raftadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Compile-time interface satisfaction checks
// ---------------------------------------------------------------------------

// Verify that *hostAdapter satisfies both halves of a node host, the data
// host (service.Host) and the Raft-admin host (raftadmin.Host), at compile
// time. This ensures that any future additions to either interface that are
// not implemented on hostAdapter will cause a build failure rather than a
// runtime panic.
var (
	_ service.Host   = (*hostAdapter)(nil)
	_ raftadmin.Host = (*hostAdapter)(nil)

	_ service.FeatureGatedHost = (*hostAdapter)(nil)
)

// Verify that *bootstrapHostAdapter satisfies both halves at compile time.
// bootstrapHostAdapter embeds hostAdapter and overrides SyncRead, so it must
// also satisfy the full contract.
var (
	_ service.Host   = (*bootstrapHostAdapter)(nil)
	_ raftadmin.Host = (*bootstrapHostAdapter)(nil)
)

// ---------------------------------------------------------------------------
// hostAdapter interface satisfaction tests
// ---------------------------------------------------------------------------

// An adapter with no host establishes nothing about its peers, so it reports no
// feature active; the running single-process host is covered by
// TestEmbeddedServerBinding_ServicePrincipals.
func TestHostAdapter_FeatureEnabledRefusesWithoutAHost(t *testing.T) {
	if (&hostAdapter{}).FeatureEnabled(1, featuregate.ServicePrincipalRecords) {
		t.Fatal("an adapter with no host reported a feature active")
	}
}

// ---------------------------------------------------------------------------
// resolveStorageSM tests
// ---------------------------------------------------------------------------

func TestResolveStorageSM_KnownBackends(t *testing.T) {
	cases := []struct {
		name     string
		backend  string
		expected string
	}{
		{
			name:     "pebble maps to pebble",
			backend:  "pebble",
			expected: "pebble",
		},
		{
			name:     "mvcc maps to mvcc",
			backend:  "mvcc",
			expected: "mvcc",
		},
		{
			name:     "file maps to pebble",
			backend:  "file",
			expected: "pebble",
		},
		{
			name:     "raft maps to pebble",
			backend:  "raft",
			expected: "pebble",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveStorageSM(tc.backend)
			if got != tc.expected {
				t.Fatalf("resolveStorageSM(%q): got %q, want %q", tc.backend, got, tc.expected)
			}
		})
	}
}

func TestResolveStorageSM_UnknownBackend(t *testing.T) {
	cases := []struct {
		name    string
		backend string
	}{
		{
			name:    "completely unknown string",
			backend: "rocksdb",
		},
		{
			name:    "numeric string",
			backend: "12345",
		},
		{
			name:    "mixed case is not matched",
			backend: "Pebble",
		},
		{
			name:    "uppercase is not matched",
			backend: "MVCC",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveStorageSM(tc.backend)
			if got != "pebble" {
				t.Fatalf("resolveStorageSM(%q): got %q, want %q", tc.backend, got, "pebble")
			}
		})
	}
}

func TestResolveStorageSM_EmptyString(t *testing.T) {
	got := resolveStorageSM("")
	if got != "pebble" {
		t.Fatalf("resolveStorageSM(%q): got %q, want %q", "", got, "pebble")
	}
}

func TestResolveStorageSM_EmptyString_IsConsistentDefault(t *testing.T) {
	// Verify that empty string produces the same result as an explicitly
	// unknown backend, confirming a single default code path.
	empty := resolveStorageSM("")
	unknown := resolveStorageSM("nonexistent-backend")
	if empty != unknown {
		t.Fatalf("expected empty and unknown backends to resolve identically: got %q vs %q", empty, unknown)
	}
}
