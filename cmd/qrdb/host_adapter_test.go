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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/raftadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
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

// The desktop's node decides every feature as a host that gates none does: a
// raft node refuses the pending-user TTL, whose check asks the gate alone, and
// its adapter reports no feature active, one this build does not have among
// them. The standalone node is its own whole cluster.
func TestEmbeddedServerBinding_GatesNoFeature(t *testing.T) {
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) {
			esb := newAuditEmbedded(t)
			if err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", RaftEnabled: raft, DataDir: t.TempDir()}); err != nil {
				t.Fatalf("StartEmbedded: %v", err)
			}
			t.Cleanup(func() { _ = esb.StopEmbedded() })

			users, ok := esb.svcNode.User.(user.PendingTTLGated)
			if !ok {
				t.Fatalf("user service %T reports no pending-user TTL gate", esb.svcNode.User)
			}
			err := users.PendingTTLActive()
			var inactive *feature.NotActiveError
			if refused := errors.As(err, &inactive) && inactive.Feature == featuregate.PendingUserTTL; refused != raft {
				t.Errorf("pending-user TTL gate = %v, want refused %v", err, raft)
			}
			if !raft {
				return
			}
			adapter := &hostAdapter{Host: esb.host}
			if gated, ok := any(adapter).(service.FeatureGatedHost); ok {
				t.Errorf("the adapter decides features; one absent from the build is active: %v",
					gated.FeatureEnabled(defaultShardID, "absent-from-this-build"))
			}
			principals := principalsHost{hostAdapter: adapter}
			for f, want := range map[feature.Feature]bool{
				featuregate.ServicePrincipalRecords: true,
				featuregate.PendingUserTTL:          false,
				"absent-from-this-build":            false,
			} {
				if got := principals.FeatureEnabled(defaultShardID, f); got != want {
					t.Errorf("principal store's host: %s active = %v, want %v", f, got, want)
				}
			}
		})
	}
}

// Without a host nothing is established about its peers, and a node with no
// transaction service has no store to keep the records in.
func TestPrincipalsHost_RefusesWithoutAHost(t *testing.T) {
	for name, h := range map[string]principalsHost{"no adapter": {}, "no host": {hostAdapter: &hostAdapter{}}} {
		if h.FeatureEnabled(defaultShardID, featuregate.ServicePrincipalRecords) {
			t.Errorf("%s: the principal records are active", name)
		}
	}
	if _, err := buildServicePrincipals(&lifecycle.Node{}, &hostAdapter{}, nil); !errors.Is(err, lifecycle.ErrTransactionServiceRequired) {
		t.Errorf("build over a node with no transaction service = %v", err)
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
