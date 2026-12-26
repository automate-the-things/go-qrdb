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
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// TestPebbleStateMachine_TSWriteCommitFailureRollsBack: an admitted Update
// whose time-series write is staged in the update's batch, and whose batch
// commit then fails, leaves nothing behind: the write commits with the entry
// or not at all, so after a reopen lastApplied has not moved past the
// earlier entry and the failed entry's point is absent, while the earlier
// entry's point stays.
func TestPebbleStateMachine_TSWriteCommitFailureRollsBack(t *testing.T) {
	at := time.Unix(0, 1_700_000_000_000_000_000)
	later := at.Add(time.Second)
	writes := []struct {
		name   string
		encode func(ts int64, v float64) ([]byte, error)
	}{
		{"TSWrite", func(ts int64, v float64) ([]byte, error) {
			return protocol.EncodeTSWrite("cpu.usage", ts, v, nil)
		}},
		{"TSWritePoint", func(ts int64, v float64) ([]byte, error) {
			return protocol.EncodeTSWritePoint("cpu.usage", ts, v, nil)
		}},
	}
	for _, w := range writes {
		t.Run(w.name, func(t *testing.T) {
			fs := vfs.NewMem()
			open := func() *PebbleStateMachine {
				t.Helper()
				s := NewPebbleStateMachine(&pebble.Options{FS: fs})
				s.enableTimeSeries = true
				if _, err := s.Open(context.Background(), "sm", nil); err != nil {
					t.Fatalf("Open: %v", err)
				}
				return s
			}
			update := func(s *PebbleStateMachine, index uint64, ts time.Time, v float64) (sm.Result, error) {
				cmd := mustEncodeTS(w.encode(ts.UnixNano(), v))
				results := make([]sm.Result, 1)
				err := s.Update(context.Background(), []sm.Entry{{Index: index, Cmd: cmd}}, results)
				return results[0], err
			}

			s := open()
			if res, err := update(s, 1, at, 1.5); err != nil || res.Value != 1 {
				_ = s.Close(context.Background())
				t.Fatalf("first Update = %+v, %v; want it applied", res, err)
			}

			commitFailed := errors.New("injected batch commit failure")
			orig := commitPebbleBatch
			commitPebbleBatch = func(*pebble.Batch) error { return commitFailed }
			_, err := update(s, 2, later, 2.5)
			commitPebbleBatch = orig
			if !errors.Is(err, commitFailed) {
				_ = s.Close(context.Background())
				t.Fatalf("Update with a failed commit = %v; want the commit failure", err)
			}
			if err := s.Close(context.Background()); err != nil {
				t.Fatalf("Close: %v", err)
			}

			s = open()
			defer func() { _ = s.Close(context.Background()) }()
			if applied := rawLastApplied(t, s); applied != 1 {
				t.Fatalf("lastApplied after reopen = %d; want 1: the failed Update moved it", applied)
			}
			res, err := s.Lookup(context.Background(), timeseries.TSQueryRequest{Metric: "cpu.usage", Start: at.Add(-time.Second), End: later.Add(time.Second)})
			if err != nil {
				t.Fatalf("Lookup after reopen: %v", err)
			}
			points, _ := res.([]timeseries.DataPoint)
			if len(points) != 1 || points[0].Value != 1.5 {
				t.Fatalf("points after reopen = %v; want only the first entry's point: the failed Update's write outlived it", res)
			}
		})
	}
}
