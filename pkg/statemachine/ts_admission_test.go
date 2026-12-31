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

// The delete of exactly the epoch and the delete without bounds reach the
// store as different ranges.
func TestTSDelete_EpochAndNoBoundsDiffer(t *testing.T) {
	store := &mockTimeSeriesStore{}
	for name, apply := range tsDeleteMachines(t, store) {
		for _, tc := range []struct {
			name       string
			start, end int64
			compound   bool
			wantStart  int64
			wantEnd    int64
		}{
			{"marked, the epoch", 0, 0, true, 0, 0},
			{"marked, no bounds", math.MinInt64, math.MaxInt64, true, math.MinInt64, math.MaxInt64},
			{"unmarked, no bounds", 0, 0, false, 0, math.MaxInt64},
			{"unmarked, no end", 5, 0, false, 5, math.MaxInt64},
			{"unmarked, both bounds", 5, 9, false, 5, 9},
		} {
			store.deleteSeriesCalls = nil
			cmd := mustEncode(protocol.EncodeTSDeleteSeries("cpu", tc.start, tc.end, nil, tc.compound))
			if _, err := apply(cmd); err != nil {
				t.Fatalf("%s: %s: %v", name, tc.name, err)
			}
			calls := store.deleteSeriesCalls
			if len(calls) != 1 || calls[0].StartNs != tc.wantStart || calls[0].EndNs != tc.wantEnd {
				t.Errorf("%s: %s: store got %+v, want [%d, %d]", name, tc.name, calls, tc.wantStart, tc.wantEnd)
			}
		}
	}
}

// A delete that cannot be served is answered, and the next command applies.
func TestTSDelete_RefusalDoesNotStopApplies(t *testing.T) {
	store := &mockTimeSeriesStore{}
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
		store.deleteSeriesCalls = nil
		refused("reversed, marked", mustEncode(protocol.EncodeTSDeleteSeries("cpu", 9, 5, nil, true)))
		refused("reversed, unmarked", mustEncode(protocol.EncodeTSDeleteSeries("cpu", 9, 5, nil)))
		if n := len(store.deleteSeriesCalls); n != 0 {
			t.Errorf("%s: a reversed range reached the store %d times", name, n)
		}
		store.deleteSeriesErr = &timeseries.InvalidMetricError{}
		refused("refused by the store", mustEncode(protocol.EncodeTSDeleteSeries("cpu", 5, 9, nil, true)))
		store.deleteSeriesErr = nil
		if _, err := apply(mustEncode(protocol.EncodeTSDeleteSeries("cpu", 5, 9, nil, true))); err != nil {
			t.Fatalf("%s: the next command: %v", name, err)
		}
		if n := len(store.deleteSeriesCalls); n != 2 {
			t.Errorf("%s: store calls = %d, want 2", name, n)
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
