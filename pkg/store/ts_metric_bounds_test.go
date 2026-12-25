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

package store

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// TestPebbleStateMachine_TSDeleteSeries_MetricBounds applies one delete with
// and without the metric-bounds marker. Without it the points of "disk:0" go
// with the points of "disk", as on a member from before the marker.
func TestPebbleStateMachine_TSDeleteSeries_MetricBounds(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		marked bool
		remain int
	}{
		{name: "marked", marked: true, remain: 1},
		{name: "unmarked", marked: false, remain: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openStoreWithTS(t)
			results := applyExtEntries(t, s, []sm.Entry{
				{Index: 1, Cmd: mustEncode(protocol.EncodeTSWrite("disk", at.UnixNano(), 1, nil))},
				{Index: 2, Cmd: mustEncode(protocol.EncodeTSWrite("disk:0", at.UnixNano(), 2, nil))},
				{Index: 3, Cmd: mustEncode(protocol.EncodeTSDeleteSeries("disk", 0, 0, nil, tc.marked))},
			})
			if results[2].Value != 1 {
				t.Fatalf("delete result = %+v, want 1", results[2])
			}
			for metric, want := range map[string]int{"disk": 0, "disk:0": tc.remain} {
				got, err := s.Lookup(context.Background(), service.TSQueryRequest{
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
