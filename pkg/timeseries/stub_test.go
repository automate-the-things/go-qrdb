//go:build !qrdb_ts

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

package timeseries

import (
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestStubErrNotCompiledMessage verifies the disabled-feature sentinel keeps
// the established "build with -tags" message shape.
func TestStubErrNotCompiledMessage(t *testing.T) {
	want := "timeseries support not compiled: build with -tags qrdb_ts"
	if got := ErrNotCompiled.Error(); got != want {
		t.Errorf("ErrNotCompiled.Error() = %q, want %q", got, want)
	}
}

// TestStubNew verifies the stub constructor validates its input and returns
// a usable handle for a non-nil database.
func TestStubNew(t *testing.T) {
	var nilDBErr *NilDBError
	if s, err := New(nil); !errors.As(err, &nilDBErr) || s != nil {
		t.Errorf("New(nil) = (%v, %v), want (nil, *NilDBError)", s, err)
	}
}

// TestStubStorageOperations verifies every storage operation reports that
// time-series support is not compiled in. A nil batch is passed wherever the
// real build would require one: the stub never touches it.
func TestStubStorageOperations(t *testing.T) {
	s := &Storage{}
	now := time.Now()

	tests := []struct {
		name string
		op   func() error
	}{
		{"Write", func() error { return s.Write(nil, "cpu", 1.0, now, nil) }},
		{"WritePoint", func() error {
			return s.WritePoint(nil, &DataPoint{Metric: "cpu", Timestamp: now})
		}},
		{"WriteBatch", func() error {
			return s.WriteBatch(nil, []DataPoint{{Metric: "cpu", Timestamp: now}})
		}},
		{"Query", func() error {
			_, err := s.Query("cpu", now.Add(-time.Hour), now, WithTSLimit(1))
			return err
		}},
		{"QueryRich", func() error {
			_, err := s.QueryRich(&QueryRequest{Metric: "cpu", StartTime: now.Add(-time.Hour), EndTime: now})
			return err
		}},
		{"DeleteSeries", func() error {
			return s.DeleteSeries(nil, &DeleteRequest{Metric: "cpu"})
		}},
		{"GetRetentionPolicy", func() error {
			_, err := s.GetRetentionPolicy("cpu")
			return err
		}},
		{"SetRetentionPolicy", func() error {
			return s.SetRetentionPolicy(nil, "cpu", &RetentionPolicy{Duration: time.Hour})
		}},
		{"ApplyRetention", func() error {
			return s.ApplyRetention(nil, "cpu", now)
		}},
		{"ListMetrics", func() error {
			_, err := s.ListMetrics("", 0)
			return err
		}},
		{"Aggregate", func() error {
			_, err := s.Aggregate("cpu", now.Add(-time.Hour), now, AggAvg, time.Minute)
			return err
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.op(); !errors.Is(err, ErrNotCompiled) {
				t.Errorf("%s error = %v, want ErrNotCompiled", tc.name, err)
			}
		})
	}
}

// TestStubStorageZeroState verifies the stub storage closes cleanly.
func TestStubStorageZeroState(t *testing.T) {
	s := &Storage{}
	if err := s.Close(); err != nil {
		t.Errorf("Close() error = %v, want nil", err)
	}
}

func TestStubStorageViewIsReceiver(t *testing.T) {
	s := &Storage{}
	if got := s.View(nil); got != s {
		t.Fatalf("View(nil) = %p, want the receiver %p", got, s)
	}
}

func TestStubStorageViewQueryRefuses(t *testing.T) {
	s := &Storage{}
	if _, err := s.View(nil).Query("m", time.Now(), time.Now()); !errors.Is(err, ErrNotCompiled) {
		t.Fatalf("View(nil).Query error = %v, want ErrNotCompiled", err)
	}
}

// TestStubDataTypeValidation verifies the stub retains real validation
// behavior on the pure data types shared with untagged wire handlers.
func TestStubDataTypeValidation(t *testing.T) {
	now := time.Now()

	tests := []struct {
		name    string
		err     error
		wantMsg string
	}{
		{
			name:    "valid data point",
			err:     (&DataPoint{Metric: "cpu", Timestamp: now}).Validate(),
			wantMsg: "",
		},
		{
			name:    "empty metric",
			err:     (&DataPoint{Timestamp: now}).Validate(),
			wantMsg: "timeseries: metric name must not be empty",
		},
		{
			name:    "zero timestamp",
			err:     (&DataPoint{Metric: "cpu"}).Validate(),
			wantMsg: "timeseries: timestamp must not be zero",
		},
		{
			name:    "empty write request",
			err:     (&WriteRequest{}).Validate(),
			wantMsg: "timeseries: WriteRequest.Validate: no data points to write",
		},
		{
			name: "inverted query range",
			err: (&QueryRequest{
				Metric:    "cpu",
				StartTime: now,
				EndTime:   now.Add(-time.Hour),
			}).Validate(),
			wantMsg: (&InvalidTimeRangeError{Start: now, End: now.Add(-time.Hour)}).Error(),
		},
		{
			name:    "delete request without metric",
			err:     (&DeleteRequest{}).Validate(),
			wantMsg: "timeseries: metric name must not be empty",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.wantMsg == "" {
				if tc.err != nil {
					t.Errorf("Validate() error = %v, want nil", tc.err)
				}
				return
			}
			if tc.err == nil || tc.err.Error() != tc.wantMsg {
				t.Errorf("Validate() error = %v, want %q", tc.err, tc.wantMsg)
			}
		})
	}
}

// TestStubAggFunc verifies the AggFunc helpers behave identically to the
// real package.
func TestStubAggFunc(t *testing.T) {
	tests := []struct {
		fn    AggFunc
		valid bool
		name  string
	}{
		{AggNone, false, "none"},
		{AggAvg, true, "avg"},
		{AggSum, true, "sum"},
		{AggMin, true, "min"},
		{AggMax, true, "max"},
		{AggCount, true, "count"},
		{AggPercentile, true, "percentile"},
		{AggFirst, true, "first"},
		{AggLast, true, "last"},
		{AggFunc(99), false, "unknown"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.fn.IsValid(); got != tc.valid {
				t.Errorf("IsValid() = %v, want %v", got, tc.valid)
			}
			if got := tc.fn.String(); got != tc.name {
				t.Errorf("String() = %q, want %q", got, tc.name)
			}
		})
	}
}

// TestStubQueryOptions verifies the query option constructors resolve into
// the expected TSQueryOptions.
func TestStubQueryOptions(t *testing.T) {
	tags := map[string]string{"host": "a"}
	got := ApplyTSQueryOptions([]TSQueryOption{WithTags(tags), WithTSLimit(7), WithDescending()})
	if got.Tags["host"] != "a" || got.Limit != 7 || !got.Descending {
		t.Errorf("ApplyTSQueryOptions = %+v, want tags host=a, limit 7, descending", got)
	}
}

// TestStubRefusalIsAnAbsentCapabilityNotAFault is the narrow half of
// go-qrdb#520. ErrNotCompiled used to be a bare errors.New, so the Apply
// classifier could not tell "this build has no time-series" from "the storage
// under this replica is broken" and took the fatal branch: one refused write
// halted the shard, and every later linearizable read on it — including plain
// KV reads on unrelated keys — burned the caller's deadline.
func TestStubRefusalIsAnAbsentCapabilityNotAFault(t *testing.T) {
	capErr, ok := protocol.AsCapabilityError(ErrNotCompiled)
	if !ok {
		t.Fatal("ErrNotCompiled is not recognised as an absent capability; a refused " +
			"time-series write would halt the state machine (go-qrdb#520)")
	}
	if got, want := capErr.Capability(), "timeseries"; got != want {
		t.Errorf("Capability() = %q, want %q", got, want)
	}
}

// TestStubStorageRefusalsAreAllAbsentCapabilities walks the write operations
// that reach a Raft state machine. Every one of them must refuse in a way the
// classifier forgives; one that does not is a shard-killing entry point.
func TestStubStorageRefusalsAreAllAbsentCapabilities(t *testing.T) {
	s := &Storage{}
	for name, op := range map[string]func() error{
		"Write":              func() error { return s.Write(nil, "m", 1, time.Now(), nil) },
		"WritePoint":         func() error { return s.WritePoint(nil, &DataPoint{Metric: "m", Timestamp: time.Now()}) },
		"WriteBatch":         func() error { return s.WriteBatch(nil, []DataPoint{{Metric: "m", Timestamp: time.Now()}}) },
		"DeleteSeries":       func() error { return s.DeleteSeries(nil, &DeleteRequest{Metric: "m"}) },
		"SetRetentionPolicy": func() error { return s.SetRetentionPolicy(nil, "m", &RetentionPolicy{}) },
		"ApplyRetention":     func() error { return s.ApplyRetention(nil, "m", time.Now()) },
	} {
		t.Run(name, func(t *testing.T) {
			err := op()
			if err == nil {
				t.Fatalf("%s returned nil in the stub build", name)
			}
			if _, ok := protocol.AsCapabilityError(err); !ok {
				t.Errorf("%s refusal %v is not an absent capability; it would halt Apply", name, err)
			}
		})
	}
}
