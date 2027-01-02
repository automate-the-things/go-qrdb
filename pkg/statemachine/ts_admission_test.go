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

package statemachine

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// tsDeleteMachines applies one command per call to each state machine that
// carries a configured TimeSeriesStore.
func tsDeleteMachines(t *testing.T, ts TimeSeriesStore) map[string]func(cmd []byte) (sm.Result, error) {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	fast := NewFastStateMachine(1, 1, stg, WithTimeSeriesStore(ts))
	kv := NewKVStateMachine(NewStandardBackend(), WithKVTimeSeriesStore(ts))
	regular := NewRegularStateMachine(WithRegularTimeSeriesStore(ts))

	var index uint64
	return map[string]func(cmd []byte) (sm.Result, error){
		"fast": func(cmd []byte) (sm.Result, error) {
			index++
			results := make([]sm.Result, 1)
			err := fast.Update(t.Context(), []sm.Entry{{Index: index, Cmd: cmd}}, results)
			return results[0], err
		},
		"kv": func(cmd []byte) (sm.Result, error) {
			results := make([]sm.Result, 1)
			err := kv.Update([]sm.Entry{{Cmd: cmd}}, results)
			return results[0], err
		},
		"regular": func(cmd []byte) (sm.Result, error) {
			results := make([]sm.Result, 1)
			err := regular.Update(t.Context(), []sm.Entry{{Cmd: cmd}}, results)
			return results[0], err
		},
	}
}

// exactTSStore is a mockTimeSeriesStore that takes exact delete bounds and
// records them.
type exactTSStore struct {
	*mockTimeSeriesStore
	exact []deleteSeriesCall
}

func (s *exactTSStore) DeleteSeriesRange(metric string, startNs, endNs int64, tags map[string]string) error {
	s.exact = append(s.exact, deleteSeriesCall{Metric: metric, StartNs: startNs, EndNs: endNs, Tags: tags})
	return s.deleteSeriesErr
}

// The delete of exactly the epoch and the delete without bounds reach the
// store as different ranges.
func TestTSDelete_EpochAndNoBoundsDiffer(t *testing.T) {
	store := &exactTSStore{mockTimeSeriesStore: &mockTimeSeriesStore{}}
	for name, apply := range tsDeleteMachines(t, store) {
		for _, tc := range []struct {
			name       string
			start, end int64
			compound   bool
		}{
			{"marked, the epoch", 0, 0, true},
			{"marked, no bounds", math.MinInt64, math.MaxInt64, true},
			{"unmarked, no bounds", 0, 0, false},
			{"unmarked, no end", 5, 0, false},
			{"unmarked, both bounds", 5, 9, false},
		} {
			store.exact, store.deleteSeriesCalls = nil, nil
			cmd := mustEncode(protocol.EncodeTSDeleteSeries("cpu", tc.start, tc.end, map[string]string{"host": "a"}, tc.compound))
			if _, err := apply(cmd); err != nil {
				t.Fatalf("%s: %s: %v", name, tc.name, err)
			}
			got, other := store.deleteSeriesCalls, store.exact
			if tc.compound {
				got, other = other, got
			}
			if len(got) != 1 || len(other) != 0 || got[0].Metric != "cpu" || got[0].StartNs != tc.start || got[0].EndNs != tc.end || got[0].Tags["host"] != "a" {
				t.Errorf("%s: %s: DeleteSeries got %+v and DeleteSeriesRange %+v, want the bounds of the command in one of them",
					name, tc.name, store.deleteSeriesCalls, store.exact)
			}
		}
	}
}

// heldTSStore holds the times of one metric's points. It reads the bounds of
// DeleteSeries as every store could before a command named both of them: 0 is
// no bound.
type heldTSStore struct {
	*mockTimeSeriesStore
	held []int64
}

func (s *heldTSStore) DeleteSeries(_ string, startNs, endNs int64, _ map[string]string) error {
	s.held = slices.DeleteFunc(s.held, func(ns int64) bool {
		return (startNs == 0 || ns >= startNs) && (endNs == 0 || ns <= endNs)
	})
	return nil
}

// exactHeldTSStore is a heldTSStore that takes exact bounds as well.
type exactHeldTSStore struct{ *heldTSStore }

func (s exactHeldTSStore) DeleteSeriesRange(_ string, startNs, endNs int64, _ map[string]string) error {
	s.held = slices.DeleteFunc(s.held, func(ns int64) bool { return ns >= startNs && ns <= endNs })
	return nil
}

// TestTSDelete_ExactlyTheEpoch: a marked delete of 1970's first nanosecond
// never removes the point after it. A store that takes exact bounds removes
// the one point; any other keeps them all and the command is refused.
func TestTSDelete_ExactlyTheEpoch(t *testing.T) {
	cmd := mustEncode(protocol.EncodeTSDeleteSeries("cpu", 0, 0, nil, true))
	held := &heldTSStore{mockTimeSeriesStore: &mockTimeSeriesStore{}}
	for _, tc := range []struct {
		name    string
		store   TimeSeriesStore
		left    []int64
		refused bool
	}{
		{name: "exact bounds", store: exactHeldTSStore{held}, left: []int64{1}},
		{name: "bounds of 0 are none", store: held, left: []int64{0, 1}, refused: true},
	} {
		for name, apply := range tsDeleteMachines(t, tc.store) {
			held.held = []int64{0, 1}
			res, err := apply(cmd)
			if err != nil {
				t.Fatalf("%s: %s: Update error %v, want an answer", name, tc.name, err)
			}
			if _, kind, ok := protocol.DecodeAppErrorKind(res.Data); ok != tc.refused || (ok && kind != protocol.AppErrorCapability) {
				t.Errorf("%s: %s: result %q, want a missing capability = %v", name, tc.name, res.Data, tc.refused)
			}
			if !slices.Equal(held.held, tc.left) {
				t.Errorf("%s: %s: points left at %v ns, want %v", name, tc.name, held.held, tc.left)
			}
		}
	}
}

// TestTSDelete_UnmarkedZeroIsNoBound replays commands committed before the
// marker. A 0 in one of them is a bound the command does not name, so it is
// not compared with the other one: every such command reaches the store, and
// only a range with two bounds can be reversed.
func TestTSDelete_UnmarkedZeroIsNoBound(t *testing.T) {
	held := &heldTSStore{mockTimeSeriesStore: &mockTimeSeriesStore{}}
	for _, tc := range []struct {
		name       string
		start, end int64
		left       []int64
		refused    bool
	}{
		{name: "no start, end before 1970", end: -2, left: []int64{-1, 0, 1, 2}},
		{name: "no start", end: 1, left: []int64{2}},
		{name: "no end", start: 1, left: []int64{-3, -2, -1, 0}},
		{name: "no end, start before 1970", start: -1, left: []int64{-3, -2}},
		{name: "no bounds"},
		{name: "both", start: -2, end: 1, left: []int64{-3, 2}},
		{name: "both, reversed", start: 1, end: -2, left: []int64{-3, -2, -1, 0, 1, 2}, refused: true},
	} {
		cmd := mustEncode(protocol.EncodeTSDeleteSeries("cpu", tc.start, tc.end, nil, false))
		for name, apply := range tsDeleteMachines(t, held) {
			held.held = []int64{-3, -2, -1, 0, 1, 2}
			res, err := apply(cmd)
			if err != nil {
				t.Fatalf("%s: %s: Update error %v, want an answer", name, tc.name, err)
			}
			if _, _, ok := protocol.DecodeAppErrorKind(res.Data); ok != tc.refused {
				t.Errorf("%s: %s: result %q, want a refusal = %v", name, tc.name, res.Data, tc.refused)
			}
			if !slices.Equal(held.held, tc.left) {
				t.Errorf("%s: %s: points left at %v ns, want %v", name, tc.name, held.held, tc.left)
			}
		}
	}
}

// A delete that cannot be served is answered, and the next command applies.
func TestTSDelete_RefusalDoesNotStopApplies(t *testing.T) {
	store := &exactTSStore{mockTimeSeriesStore: &mockTimeSeriesStore{}}
	for name, apply := range tsDeleteMachines(t, store) {
		refused := func(what string, cmd []byte) {
			t.Helper()
			res, err := apply(cmd)
			if err != nil {
				t.Fatalf("%s: %s: Update error %v, want an answer", name, what, err)
			}
			if _, kind, ok := protocol.DecodeAppErrorKind(res.Data); !ok || kind != protocol.AppErrorInvalid {
				t.Errorf("%s: %s: result %q, want an invalid-input refusal", name, what, res.Data)
			}
		}
		calls := func() int { return len(store.deleteSeriesCalls) + len(store.exact) }
		store.exact, store.deleteSeriesCalls = nil, nil
		refused("reversed, marked", mustEncode(protocol.EncodeTSDeleteSeries("cpu", 9, 5, nil, true)))
		refused("reversed, unmarked", mustEncode(protocol.EncodeTSDeleteSeries("cpu", 9, 5, nil, false)))
		if n := calls(); n != 0 {
			t.Errorf("%s: a reversed range reached the store %d times", name, n)
		}
		for _, marked := range []bool{false, true} {
			cmd := mustEncode(protocol.EncodeTSDeleteSeries("cpu", 5, 9, nil, marked))
			store.deleteSeriesErr = &timeseries.InvalidMetricError{}
			refused("refused by the store", cmd)
			store.deleteSeriesErr = nil
			if _, err := apply(cmd); err != nil {
				t.Fatalf("%s: the next command: %v", name, err)
			}
		}
		if n := calls(); n != 4 {
			t.Errorf("%s: store calls = %d, want 4", name, n)
		}
	}
}

// metricListStore lists its held metric names the way the time-series
// storage does: by prefix, in key order, up to a limit.
type metricListStore struct {
	*mockTimeSeriesStore
	held []string
	err  error
}

func (s *metricListStore) ListMetrics(prefix string, limit int) ([]string, error) {
	if s.err != nil {
		return nil, s.err
	}
	names := slices.Sorted(slices.Values(s.held))
	var out []string
	for _, n := range names {
		if strings.HasPrefix(n, prefix) && len(out) < limit {
			out = append(out, n)
		}
	}
	return out, nil
}

func newMetricListStore(held ...string) *metricListStore {
	return &metricListStore{mockTimeSeriesStore: &mockTimeSeriesStore{}, held: held}
}

func TestTSMetricCapRefusal_ZeroCapAdmits(t *testing.T) {
	store := newMetricListStore("cpu")
	store.err = errors.New("must not be read")
	if _, refused, err := tsMetricCapRefusal(store, []string{"mem"}, 0); refused || err != nil {
		t.Fatalf("uncapped = (%v, %v), want admitted", refused, err)
	}
}

func TestTSMetricCapRefusal_HeldMetricIsAdmittedAtTheCap(t *testing.T) {
	// "cpu.user" shares a prefix with "cpu"; only the exact name counts as held.
	store := newMetricListStore("cpu", "cpu.user")
	if _, refused, err := tsMetricCapRefusal(store, []string{"cpu", "cpu", ""}, 2); refused || err != nil {
		t.Fatalf("held metric at the cap = (%v, %v), want admitted", refused, err)
	}
}

func TestTSMetricCapRefusal_PrefixOfAHeldNameIsFresh(t *testing.T) {
	store := newMetricListStore("cpu.user")
	r, refused, err := tsMetricCapRefusal(store, []string{"cpu"}, 1)
	if !refused || err != nil {
		t.Fatalf("prefix of a held name = (%v, %v), want refused", refused, err)
	}
	if res, maxCount, ok := protocol.DecodeLimitRefusal(r.Data); !ok || res != protocol.LimitMetrics || maxCount != 1 {
		t.Fatalf("refusal = %q, want a metric limit refusal at 1", r.Data)
	}
}

func TestTSMetricCapRefusal_FreshMetricIsAdmittedUnderTheCap(t *testing.T) {
	store := newMetricListStore("cpu")
	if _, refused, err := tsMetricCapRefusal(store, []string{"mem"}, 2); refused || err != nil {
		t.Fatalf("fresh metric under the cap = (%v, %v), want admitted", refused, err)
	}
}

func TestTSMetricCapRefusal_MoreFreshMetricsThanTheCapAreRefused(t *testing.T) {
	store := newMetricListStore()
	if _, refused, err := tsMetricCapRefusal(store, []string{"a", "b", "c"}, 2); !refused || err != nil {
		t.Fatalf("three fresh metrics under a cap of 2 = (%v, %v), want refused", refused, err)
	}
}

func TestTSMetricCapRefusal_ListFailureIsAStorageError(t *testing.T) {
	store := newMetricListStore()
	store.err = errors.New("disk gone")
	_, _, err := tsMetricCapRefusal(store, []string{"a"}, 2)
	var se *StorageError
	if !errors.As(err, &se) || se.Op != "ts-metric-cap" {
		t.Fatalf("err = %v, want *StorageError{Op: ts-metric-cap}", err)
	}
}

func TestTSBatchMetrics_NamesEveryPoint(t *testing.T) {
	got := tsBatchMetrics([]protocol.TSWriteParams{{Metric: "a"}, {Metric: "b"}, {Metric: "a"}})
	if !slices.Equal(got, []string{"a", "b", "a"}) {
		t.Fatalf("tsBatchMetrics = %v", got)
	}
}
