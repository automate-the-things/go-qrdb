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

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestAdminBinding_GetTopology_Success proves the desktop Topology view's
// call (wails.ts AdminBinding.GetTopology) reaches the admin service and
// returns its topology.
func TestAdminBinding_GetTopology_Success(t *testing.T) {
	admin := newMockAdminService()
	admin.topology = &service.TopologyResponse{
		NodeID:      "node-1",
		RaftAddress: "127.0.0.1:7000",
		ShardCount:  3,
	}
	conn := newTestConnectionBinding(t, newMockKVService(), admin)
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.GetTopology()
	if err != nil {
		t.Fatalf("GetTopology: %v", err)
	}
	if resp == nil {
		t.Fatal("expected a non-nil TopologyResponse")
	}
	if resp.NodeID != "node-1" || resp.RaftAddress != "127.0.0.1:7000" || resp.ShardCount != 3 {
		t.Errorf("topology %+v, want node-1 at 127.0.0.1:7000 with 3 shards", resp)
	}
}

func TestAdminBinding_GetTopology_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.GetTopology()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

func TestAdminBinding_GetTopology_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewAdminBinding(testLogger(t), conn)

	_, err := b.GetTopology()
	if err == nil {
		t.Fatal("expected NotConnectedError")
	}
	var nce *NotConnectedError
	if !errors.As(err, &nce) {
		t.Fatalf("expected *NotConnectedError, got: %T: %v", err, err)
	}
}
