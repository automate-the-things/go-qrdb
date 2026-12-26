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

package statemachine

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestServiceDispatch_TSWritesAreRefusedPastTheMetricCap: every state machine
// answers a write past the metric cap with the refusal, and stores no point.
func TestServiceDispatch_TSWritesAreRefusedPastTheMetricCap(t *testing.T) {
	type handler func(payload []byte, revision uint64) (sm.Result, error)
	type machine struct{ write, batch, point handler }
	machines := map[string]func(ts TimeSeriesStore) machine{
		"fast": func(ts TimeSeriesStore) machine {
			f := &FastStateMachine{tsStore: ts}
			return machine{f.handleTSWrite, f.handleTSWriteBatch, f.handleTSWritePoint}
		},
		"kv": func(ts TimeSeriesStore) machine {
			k := &KVStateMachine{tsStore: ts}
			return machine{k.handleTSWrite, k.handleTSWriteBatch, k.handleTSWritePoint}
		},
		"regular": func(ts TimeSeriesStore) machine {
			r := &RegularStateMachine{tsStore: ts}
			return machine{r.handleTSWrite, r.handleTSWriteBatch, r.handleTSWritePoint}
		},
	}
	commands := map[string]struct {
		cmd  []byte
		pick func(machine) handler
	}{
		"write": {
			mustEncode(protocol.EncodeTSWrite("mem", 1, 2, nil)),
			func(m machine) handler { return m.write },
		},
		"batch": {
			mustEncode(protocol.EncodeTSWriteBatch([]protocol.TSWriteParams{{Metric: "mem", Value: 2}})),
			func(m machine) handler { return m.batch },
		},
		"point": {
			mustEncode(protocol.EncodeTSWritePoint("mem", 1, 2, nil)),
			func(m machine) handler { return m.point },
		},
	}

	for mname, build := range machines {
		for cname, c := range commands {
			t.Run(mname+"/"+cname, func(t *testing.T) {
				store := newMetricListStore("cpu")
				handle := c.pick(build(store))

				res, err := handle(protocol.AppendTSMetricCap(c.cmd, 1)[1:], 7)
				if err != nil {
					t.Fatalf("a refusal is a result, got error %v", err)
				}
				resource, maxCount, ok := protocol.DecodeLimitRefusal(res.Data)
				if !ok || resource != protocol.LimitMetrics || maxCount != 1 || res.Value != 0 {
					t.Fatalf("result = %+v, want a metric limit refusal at 1", res)
				}
				if n := len(store.getWritePointCalls()) + len(store.getWriteBatchCalls()); n != 0 {
					t.Fatalf("%d writes reached the store, want none", n)
				}

				// The same command under a cap of two is stored.
				res, err = handle(protocol.AppendTSMetricCap(c.cmd, 2)[1:], 7)
				if err != nil || res.Value != 7 {
					t.Fatalf("under the cap = (%+v, %v), want revision 7", res, err)
				}
				if n := len(store.getWritePointCalls()) + len(store.getWriteBatchCalls()); n != 1 {
					t.Fatalf("%d writes reached the store, want 1", n)
				}
			})
		}
	}
}

// TestQueryMVCC_ScanChanges: a change scan passes its window to the store and
// returns the store's answer or error; without a store it is refused.
func TestQueryMVCC_ScanChanges(t *testing.T) {
	q := MVCCScanChangesQuery{StartRevision: 3, EndRevision: 9, Prefix: []byte("p/"), Limit: 5}
	for name, query := range map[string]interface{}{"value": q, "pointer": &q} {
		t.Run(name, func(t *testing.T) {
			ms := &mockMVCCStore{scanResult: "changes"}
			got, handled, err := queryMVCC(ms, query)
			if err != nil || !handled || got != "changes" {
				t.Fatalf("queryMVCC = (%v, %v, %v), want the store's answer", got, handled, err)
			}
			if len(ms.scanCalls) != 1 {
				t.Fatalf("%d scans reached the store, want 1", len(ms.scanCalls))
			}
			if c := ms.scanCalls[0]; c.startRev != 3 || c.endRev != 9 || string(c.prefix) != "p/" || c.limit != 5 {
				t.Fatalf("scan = %+v, want the window of the query", c)
			}

			scanErr := errors.New("no revision index")
			if _, handled, err = queryMVCC(&mockMVCCStore{scanErr: scanErr}, query); !handled || !errors.Is(err, scanErr) {
				t.Fatalf("failed scan = (%v, %v), want the store's error", handled, err)
			}

			var snc *ServiceNotConfiguredError
			if _, handled, err = queryMVCC(nil, query); !handled || !errors.As(err, &snc) || snc.Service != "mvcc" {
				t.Fatalf("no store = (%v, %v), want ServiceNotConfiguredError", handled, err)
			}
		})
	}
}
