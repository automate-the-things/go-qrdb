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

//go:build !integration

package main

import (
	"context"
	"errors"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

func newForwardingPlacements(t *testing.T) *placement.Store {
	t.Helper()
	store, err := placement.NewStore(lifecycle.NewKVStoreAdapter(newMockKVStore(map[string][]byte{})))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// TestPlacementChanges: the node's feed, or no watcher at all -- never a
// typed nil a caller would take for one.
func TestPlacementChanges(t *testing.T) {
	if placementChanges(nil) != nil || placementChanges(&lifecycle.Node{}) != nil {
		t.Fatal("a node with no feed yielded a watcher")
	}
	feed := newForwardingPlacements(t)
	if placementChanges(&lifecycle.Node{PlacementChanges: feed}) == nil {
		t.Fatal("the node's feed was lost")
	}
}

// TestReplicaForwardingOption_ComposesOnARaftNode: a raft node with a
// placement table forwards by default.
func TestReplicaForwardingOption_ComposesOnARaftNode(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := &startFlags{Config: qrdbconfig.Config{ReplicaForwarding: qrdbconfig.ReplicaForwardingConfig{Enabled: qrdbconfig.BoolPtr(true), Timeout: "3s"}, Raft: qrdbconfig.RaftConfig{RaftAddress: "127.0.0.1:63099"}}}
	opt, err := replicaForwardingOption(ctx, f, false, newForwardingPlacements(t),
		newMockKVStore(map[string][]byte{}), &minimalAdminServicer{}, &mockMVCCKVServicer{mockKVServicer: &mockKVServicer{}},
		&mockLeaseServicer{}, &mockWatchServicer{})
	if err != nil || opt == nil {
		t.Fatalf("replicaForwardingOption = %v, %v; want the forwarding option", opt, err)
	}
}

// TestReplicaForwardingOption_RefusesUnwiredServices: forwarding asked for on
// a raft node whose services are not wired fails at the embedded client
// rather than start a locator it cannot read through.
func TestReplicaForwardingOption_RefusesUnwiredServices(t *testing.T) {
	f := &startFlags{Config: qrdbconfig.Config{ReplicaForwarding: qrdbconfig.ReplicaForwardingConfig{Enabled: qrdbconfig.BoolPtr(true), Timeout: "3s"}}}
	opt, err := replicaForwardingOption(context.Background(), f, false, newForwardingPlacements(t), nil, nil, nil, nil, nil)
	if err == nil || opt != nil {
		t.Fatalf("replicaForwardingOption = %v, %v; want the embedded client's error", opt, err)
	}
}

// TestReplicaForwardingOption_NotComposedWhereNothingForwards: off, a
// standalone node, or no placement table compose nothing; a bad timeout is
// the config's validation error.
func TestReplicaForwardingOption_NotComposedWhereNothingForwards(t *testing.T) {
	ctx := context.Background()
	on := &startFlags{Config: qrdbconfig.Config{ReplicaForwarding: qrdbconfig.ReplicaForwardingConfig{Enabled: qrdbconfig.BoolPtr(true)}}}
	for name, tc := range map[string]struct {
		f          *startFlags
		standalone bool
		placements replicaforward.PlacementWatcher
	}{
		"turned off":   {f: &startFlags{Config: qrdbconfig.Config{ReplicaForwarding: qrdbconfig.ReplicaForwardingConfig{Enabled: qrdbconfig.BoolPtr(false)}}}, placements: newForwardingPlacements(t)},
		"standalone":   {f: on, standalone: true, placements: newForwardingPlacements(t)},
		"no placement": {f: on},
	} {
		opt, err := replicaForwardingOption(ctx, tc.f, tc.standalone, tc.placements, nil, nil, nil, nil, nil)
		if err != nil || opt != nil {
			t.Errorf("%s: replicaForwardingOption = %v, %v; want nothing", name, opt, err)
		}
	}
	bad := &startFlags{Config: qrdbconfig.Config{ReplicaForwarding: qrdbconfig.ReplicaForwardingConfig{Enabled: qrdbconfig.BoolPtr(true), Timeout: "never"}}}
	var ve *qrdbconfig.ValidationError
	if _, err := replicaForwardingOption(ctx, bad, false, newForwardingPlacements(t), nil, nil, nil, nil, nil); !errors.As(err, &ve) {
		t.Fatalf("a bad timeout = %v; want the config validation error", err)
	}
}
