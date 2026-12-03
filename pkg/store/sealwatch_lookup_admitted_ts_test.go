// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// A time-series Lookup admitted before the seal gate closes reads through its
// admission and finishes in the drain; one arriving after the close refuses.
func TestPebbleStateMachine_LookupAdmittedTimeSeriesAcrossGateCloseFinishes(t *testing.T) {
	at := time.Unix(0, 1_700_000_000_000_000_000)
	queries := []struct {
		name  string
		query interface{}
		check func(t *testing.T, res interface{})
	}{
		{"timeseries.TSQueryRequest", timeseries.TSQueryRequest{Metric: "cpu.usage", Start: at.Add(-time.Second), End: at.Add(time.Second)}, func(t *testing.T, res interface{}) {
			points, ok := res.([]timeseries.DataPoint)
			if !ok {
				t.Fatalf("Lookup result = %T, want []timeseries.DataPoint", res)
			}
			if len(points) != 1 || points[0].Value != 1.5 {
				t.Fatalf("got points %v in the drain, want the one written", points)
			}
		}},
		{"timeseries.TSListMetricsRequest", timeseries.TSListMetricsRequest{Limit: 10}, func(t *testing.T, res interface{}) {
			metrics, ok := res.([]string)
			if !ok {
				t.Fatalf("Lookup result = %T, want []string", res)
			}
			if len(metrics) != 1 || metrics[0] != "cpu.usage" {
				t.Fatalf("got metrics %v in the drain, want [cpu.usage]", metrics)
			}
		}},
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			var gate quiesce.Gate
			fs := &heldWALFS{FS: vfs.NewMem(), gate: &gate}
			s := NewPebbleStateMachine(&pebble.Options{FS: fs})
			s.enableTimeSeries = true
			if _, err := s.Open(context.Background(), "sm", nil); err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()
			defer gate.Reopen()
			applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeTSWrite("cpu.usage", at.UnixNano(), 1.5, nil))}})

			var closed bool
			lookupAdmittedHook = func() {
				closed = true
				gate.Close()
			}
			defer func() { lookupAdmittedHook = nil }()

			res, err := s.Lookup(context.Background(), q.query)
			if !closed {
				t.Fatal("Lookup never reached the admitted hook")
			}
			if err != nil {
				t.Fatalf("Lookup admitted before the close = %v; want it to finish in the drain", err)
			}
			q.check(t, res)
			if err := gate.Drain(10 * time.Second); err != nil {
				t.Fatalf("Drain after the admitted lookup finished: %v", err)
			}

			lookupAdmittedHook = nil
			var sealed *pebbleStorage.SealedError
			if _, err := s.Lookup(context.Background(), q.query); !errors.As(err, &sealed) {
				t.Fatalf("Lookup after the close = %v; want a *SealedError", err)
			}
		})
	}
}
