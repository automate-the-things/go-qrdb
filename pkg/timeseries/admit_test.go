//go:build qrdb_ts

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

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// failingGetReader is a storage.Reader whose point reads fail.
type failingGetReader struct {
	storage.Reader
}

func (failingGetReader) Get([]byte) ([]byte, error) { return nil, errors.New("disk gone") }

func storageHolding(t *testing.T, metrics ...string) *Storage {
	t.Helper()
	s := newStorage(t)
	for _, m := range metrics {
		if err := write(t, s, m, 1, ts(2026, 2, 24, 10, 0, 0), nil); err != nil {
			t.Fatalf("write %s: %v", m, err)
		}
	}
	return s
}

func assertMetricLimit(t *testing.T, err error, maxMetrics uint32) {
	t.Helper()
	var le *MetricLimitError
	if !errors.As(err, &le) || le.Max != maxMetrics {
		t.Fatalf("err = %v, want *MetricLimitError{Max: %d}", err, maxMetrics)
	}
}

func TestAdmitMetrics_ZeroCapAdmitsEverything(t *testing.T) {
	s := storageHolding(t, "cpu", "mem")
	if err := AdmitMetrics(s.stg, []string{"disk", "net"}, 0); err != nil {
		t.Fatalf("uncapped AdmitMetrics = %v", err)
	}
}

func TestAdmitMetrics_HeldMetricIsAdmittedAtTheCap(t *testing.T) {
	s := storageHolding(t, "cpu", "mem")
	if err := AdmitMetrics(s.stg, []string{"cpu", "mem", "cpu", ""}, 2); err != nil {
		t.Fatalf("AdmitMetrics of held metrics at the cap = %v", err)
	}
}

func TestAdmitMetrics_FreshMetricIsRefusedAtTheCap(t *testing.T) {
	s := storageHolding(t, "cpu", "mem")
	assertMetricLimit(t, AdmitMetrics(s.stg, []string{"cpu", "disk"}, 2), 2)
}

func TestAdmitMetrics_FreshMetricIsAdmittedUnderTheCap(t *testing.T) {
	s := storageHolding(t, "cpu")
	if err := AdmitMetrics(s.stg, []string{"mem", "mem"}, 2); err != nil {
		t.Fatalf("AdmitMetrics under the cap = %v", err)
	}
}

func TestAdmitMetrics_MoreFreshMetricsThanTheCapAreRefused(t *testing.T) {
	s := storageHolding(t)
	assertMetricLimit(t, AdmitMetrics(s.stg, []string{"a", "b", "c"}, 2), 2)
}

func TestAdmitMetrics_ReadFailureIsAReadError(t *testing.T) {
	s := storageHolding(t)
	err := AdmitMetrics(failingGetReader{Reader: s.stg}, []string{"a"}, 2)
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("err = %v, want *ReadError", err)
	}
}

func TestMetricLimitError_NamesTheCap(t *testing.T) {
	if got, want := (&MetricLimitError{Max: 3}).Error(), "timeseries: shard holds its limit of 3 metric names"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
