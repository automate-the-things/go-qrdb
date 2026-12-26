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

//go:build raft

package statemachine

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	gocodecmsgpack "github.com/jeremyhahn/go-codec/pkg/msgpack"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	vectorStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// applyVectorCmd applies one command to fsm and fails the test on an error.
func applyVectorCmd(t *testing.T, fsm *VectorConsensusFSM, index uint64, cmd *VectorCommand) {
	t.Helper()
	results := make([]sm.Result, 1)
	entries := []sm.Entry{{Index: index, Cmd: encodeVectorCmd(t, cmd)}}
	if err := fsm.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update(%v) error = %v", cmd.Op, err)
	}
}

// newMetricNamespaceFSM returns an FSM over a fresh storage double holding a
// two-dimensional namespace "ns" created with metric.
func newMetricNamespaceFSM(t *testing.T, metric string) *VectorConsensusFSM {
	t.Helper()
	fsm := NewVectorConsensusFSMWithStorage(VectorShardID, 1, newMockVectorStorage(), createTestVectorLogger(t)).(*VectorConsensusFSM)
	applyVectorCmd(t, fsm, 1, &VectorCommand{Op: OpCreateNamespace, Namespace: "ns", Dimension: 2, DistanceMetric: metric})
	return fsm
}

func TestRecoverFromSnapshot_KeepsTheNamespaceMetric(t *testing.T) {
	src := newMetricNamespaceFSM(t, "dot_product")
	var snap bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), &snap, nil); err != nil {
		t.Fatalf("SaveSnapshot error = %v", err)
	}

	// The installing node's storage holds no record of the namespace yet, so
	// the metric can only come from the snapshot.
	dst := NewVectorConsensusFSMWithStorage(VectorShardID, 2, newMockVectorStorage(), createTestVectorLogger(t)).(*VectorConsensusFSM)
	if err := dst.RecoverFromSnapshot(context.Background(), &snap, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot error = %v", err)
	}
	info := dst.namespaces["ns"]
	if info == nil {
		t.Fatal("the namespace the snapshot names is missing")
	}
	if info.DistanceMetric != "dot_product" {
		t.Errorf("recovered metric = %q, want %q", info.DistanceMetric, "dot_product")
	}
}

func TestRecoverFromSnapshot_SnapshotWithoutMetricRestores(t *testing.T) {
	// A snapshot written before the metric was tracked carries name and
	// dimension only.
	data, err := gocodecmsgpack.New[map[string]map[string]any]().Marshal(map[string]map[string]any{"ns": {"name": "ns", "dim": 2}})
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	var snap bytes.Buffer
	if err := binary.Write(&snap, binary.BigEndian, uint32(len(data))); err != nil {
		t.Fatalf("write length prefix: %v", err)
	}
	snap.Write(data)

	storage := newMockVectorStorage()
	storage.namespaces["ns"] = &vectorStorage.NamespaceInfo{Name: "ns", Dimension: 2, DistanceMetric: "cosine"}
	dst := NewVectorConsensusFSMWithStorage(VectorShardID, 2, storage, createTestVectorLogger(t)).(*VectorConsensusFSM)
	if err := dst.RecoverFromSnapshot(context.Background(), &snap, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot error = %v", err)
	}
	want := ConsensusNamespaceInfo{Name: "ns", Dimension: 2}
	if info := dst.namespaces["ns"]; info == nil || *info != want {
		t.Errorf("recovered namespace = %+v, want %+v", info, want)
	}
	if got := storage.namespaces["ns"].DistanceMetric; got != "cosine" {
		t.Errorf("stored metric after the install = %q, want %q", got, "cosine")
	}
}
