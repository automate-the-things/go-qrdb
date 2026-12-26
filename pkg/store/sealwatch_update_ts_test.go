// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build qrdb_ts

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// rawLastApplied reads the persisted last-applied index straight from the
// database, past the seal watch.
func rawLastApplied(t *testing.T, s *PebbleStateMachine) uint64 {
	t.Helper()
	val, closer, err := s.db.Get([]byte(metaKeyLastApplied))
	if errors.Is(err, pebble.ErrNotFound) {
		return 0
	}
	if err != nil {
		t.Fatalf("read last applied: %v", err)
	}
	defer func() { _ = closer.Close() }()
	return decodeLastApplied(val)
}

// TestPebbleStateMachine_TSWriteAcrossGateCloseAfterUpdateAdmits: a gate
// close after Update admitted cannot turn the entry's time-series write
// into a refusal result while lastApplied moves past it: the write is staged
// in the update's batch under its admission, so it is applied with the
// entry: the update succeeds, lastApplied covers it and the point is
// readable after the gate reopens. The failure side (a commit that fails
// leaves lastApplied and the point absent) is
// TestPebbleStateMachine_TSWriteCommitFailureRollsBack.
func TestPebbleStateMachine_TSWriteAcrossGateCloseAfterUpdateAdmits(t *testing.T) {
	at := time.Unix(0, 1_700_000_000_000_000_000)
	writes := []struct {
		name string
		cmd  []byte
	}{
		{"TSWrite", mustEncodeTS(protocol.EncodeTSWrite("cpu.usage", at.UnixNano(), 1.5, nil))},
		{"TSWritePoint", mustEncodeTS(protocol.EncodeTSWritePoint("cpu.usage", at.UnixNano(), 1.5, nil))},
	}
	for _, w := range writes {
		t.Run(w.name, func(t *testing.T) {
			var gate quiesce.Gate
			fs := &heldWALFS{FS: vfs.NewMem(), gate: &gate}
			s := NewPebbleStateMachine(&pebble.Options{FS: fs})
			s.enableTimeSeries = true
			if _, err := s.Open(context.Background(), "sm", nil); err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()
			defer gate.Reopen()

			var closed bool
			updateAdmittedHook = func() {
				closed = true
				gate.Close()
			}
			defer func() { updateAdmittedHook = nil }()

			results := make([]sm.Result, 1)
			err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: w.cmd}}, results)
			updateAdmittedHook = nil
			if !closed {
				t.Fatal("Update never reached the admitted hook")
			}
			applied := rawLastApplied(t, s)
			// The update was admitted before the gate closed, so the seal's
			// drain waits for it: it must apply, not fail on its own reads.
			if err != nil {
				t.Fatalf("Update across a gate close after admission = %v (lastApplied %d); want it applied", err, applied)
			}
			if applied != 1 {
				t.Fatalf("lastApplied = %d after a successful Update; want 1", applied)
			}
			if len(results[0].Data) != 0 || results[0].Value != 1 {
				t.Fatalf("result = %+v; want the write applied (Value 1, no refusal)", results[0])
			}
			if err := gate.Drain(10 * time.Second); err != nil {
				t.Fatalf("Drain after Update finished: %v", err)
			}
			gate.Reopen()
			res, err := s.Lookup(context.Background(), timeseries.TSQueryRequest{Metric: "cpu.usage", Start: at.Add(-time.Second), End: at.Add(time.Second)})
			if err != nil {
				t.Fatalf("Lookup after reopen: %v", err)
			}
			if points, _ := res.([]timeseries.DataPoint); len(points) != 1 || points[0].Value != 1.5 {
				t.Fatalf("points = %v; want the write lastApplied covers", res)
			}
		})
	}
}
