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

package store

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

func assertPebbleLimitRefusal(t *testing.T, r sm.Result, resource protocol.LimitResource, maxCount uint32) {
	t.Helper()
	got, gotMax, ok := protocol.DecodeLimitRefusal(r.Data)
	if !ok || got != resource || gotMax != maxCount {
		t.Fatalf("result %+v is not a limit refusal of %d at %d", r, resource, maxCount)
	}
}

func assertPebbleAdmitted(t *testing.T, r sm.Result, what string) {
	t.Helper()
	if _, _, ok := protocol.DecodeAppErrorKind(r.Data); ok {
		t.Fatalf("%s was refused: %q", what, r.Data)
	}
}

// Creates proposed through different nodes apply in log order; the cap is
// decided against the index set each applies over (go-qrdb#1088).
func TestPebbleStateMachine_IndexCreate_CapAdmitsTheLastSlotOnce(t *testing.T) {
	s := openExtendedStore(t)
	capped := protocol.IndexCreateOptions{MaxIndexes: 1}
	results := applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a_idx", "a", capped))},
		{Index: 2, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("b_idx", "b", capped))},
		{Index: 3, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a_idx", "a", capped))},
	})
	assertPebbleAdmitted(t, results[0], "the first create")
	assertPebbleLimitRefusal(t, results[1], protocol.LimitIndexes, 1)
	assertPebbleAdmitted(t, results[2], "a create naming the held index")
	if _, ok := s.indexes["b_idx"]; ok {
		t.Fatal("the refused create left an index behind")
	}
}

func TestPebbleStateMachine_TSWrite_MetricCapAdmitsTheLastSlotOnce(t *testing.T) {
	s := openStoreWithTS(t)
	now := time.Now().UnixNano()
	capped := func(cmd []byte) []byte { return protocol.AppendTSMetricCap(cmd, 1, false) }
	results := applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: capped(mustEncode(protocol.EncodeTSWrite("cpu", now, 1, nil)))},
		{Index: 2, Cmd: capped(mustEncode(protocol.EncodeTSWrite("mem", now, 1, nil)))},
		{Index: 3, Cmd: capped(mustEncode(protocol.EncodeTSWritePoint("disk", now, 1, nil)))},
		{Index: 4, Cmd: capped(mustEncode(protocol.EncodeTSWriteBatch([]protocol.TSWriteParams{
			{Metric: "cpu", Timestamp: now + 1, Value: 2},
			{Metric: "net", Timestamp: now + 1, Value: 2},
		})))},
		{Index: 5, Cmd: capped(mustEncode(protocol.EncodeTSWrite("cpu", now+2, 3, nil)))},
		{Index: 6, Cmd: mustEncode(protocol.EncodeTSWrite("mem", now, 1, nil))},
	})
	assertPebbleAdmitted(t, results[0], "the first new metric")
	assertPebbleLimitRefusal(t, results[1], protocol.LimitMetrics, 1)
	assertPebbleLimitRefusal(t, results[2], protocol.LimitMetrics, 1)
	assertPebbleLimitRefusal(t, results[3], protocol.LimitMetrics, 1)
	assertPebbleAdmitted(t, results[4], "a write to the held metric")
	assertPebbleAdmitted(t, results[5], "an uncapped write")
}
