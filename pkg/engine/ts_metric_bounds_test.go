//go:build qrdb_ts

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

package engine

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// TestMVCCEngine_TSMetricBounds applies each command with and without the
// metric-bounds marker. With it the points of "disk:0" stay; without it they
// go with the points of "disk", as on a member from before the marker, so a
// group of both kinds holds the same points while the gate is off.
func TestMVCCEngine_TSMetricBounds(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		cmd  func(marker ...bool) []byte
	}{
		{name: "delete", cmd: func(m ...bool) []byte {
			return mustEncode(protocol.EncodeTSDeleteSeries("disk", 0, 0, nil, m...))
		}},
		{name: "delete with a tag", cmd: func(m ...bool) []byte {
			return mustEncode(protocol.EncodeTSDeleteSeries("disk", 0, 0, map[string]string{"host": "a"}, m...))
		}},
		{name: "retention", cmd: func(m ...bool) []byte {
			return mustEncode(protocol.EncodeTSApplyRetention("disk", math.MaxInt64, m...))
		}},
	} {
		for _, side := range []struct {
			name   string
			cmd    []byte
			remain int
		}{
			{name: "marked", cmd: tc.cmd(true), remain: 1},
			{name: "unmarked", cmd: tc.cmd(), remain: 0},
		} {
			t.Run(tc.name+"/"+side.name, func(t *testing.T) {
				stg := memory.NewStorage()
				defer func() { _ = stg.Close() }()
				eng, err := NewMVCCEngine(stg, WithMVCCTimeSeries(newTS(t, stg)))
				if err != nil {
					t.Fatalf("NewMVCCEngine: %v", err)
				}
				defer func() { _ = eng.Close(context.Background()) }()

				tags := map[string]string{"host": "a"}
				entries := []sm.Entry{
					{Index: 1, Cmd: mustEncode(protocol.EncodeTSWrite("disk", at.UnixNano(), 1, tags))},
					{Index: 2, Cmd: mustEncode(protocol.EncodeTSWrite("disk:0", at.UnixNano(), 2, tags))},
					{Index: 3, Cmd: side.cmd},
				}
				results := make([]sm.Result, len(entries))
				if err := eng.Update(context.Background(), entries, results); err != nil {
					t.Fatalf("Update: %v", err)
				}
				if results[2].Value != 1 {
					t.Fatalf("command result = %+v, want 1", results[2])
				}
				for metric, want := range map[string]int{"disk": 0, "disk:0": side.remain} {
					got, err := eng.Lookup(context.Background(), service.TSQueryRequest{
						Metric: metric, Start: at.Add(-time.Hour), End: at.Add(time.Hour),
					})
					if err != nil {
						t.Fatalf("query %s: %v", metric, err)
					}
					if points, ok := got.([]timeseries.DataPoint); !ok || len(points) != want {
						t.Fatalf("query %s = %+v, want %d points", metric, got, want)
					}
				}
			})
		}
	}
}
