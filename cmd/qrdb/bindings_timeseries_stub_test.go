//go:build !qrdb_ts && !integration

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

package main

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newTSStubBinding creates a TimeSeriesBinding backed by a no-connection
// ConnectionBinding (the stub always returns FeatureDisabledError).
func newTSStubBinding(t *testing.T) *TimeSeriesBinding {
	t.Helper()
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	return NewTimeSeriesBinding(log, conn)
}

func assertTSFeatureDisabled(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected FeatureDisabledError, got nil")
	}
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestTSStub_NewTimeSeriesBinding(t *testing.T) {
	b := newTSStubBinding(t)
	if b == nil {
		t.Fatal("expected non-nil TimeSeriesBinding")
	}
}

func TestTSStub_Write(t *testing.T) {
	b := newTSStubBinding(t)
	assertTSFeatureDisabled(t, b.Write("", &transport.TSDataPoint{}))
}

func TestTSStub_WriteBatch(t *testing.T) {
	b := newTSStubBinding(t)
	assertTSFeatureDisabled(t, b.WriteBatch("", nil))
}

func TestTSStub_Query(t *testing.T) {
	b := newTSStubBinding(t)
	_, err := b.Query("", &transport.TSQueryRequest{})
	assertTSFeatureDisabled(t, err)
}

func TestTSStub_Aggregate(t *testing.T) {
	b := newTSStubBinding(t)
	_, err := b.Aggregate("", &transport.TSAggregateRequest{})
	assertTSFeatureDisabled(t, err)
}

func TestTSStub_WritePoint(t *testing.T) {
	b := newTSStubBinding(t)
	assertTSFeatureDisabled(t, b.WritePoint("", &transport.TSDataPoint{}))
}

func TestTSStub_RichQuery(t *testing.T) {
	b := newTSStubBinding(t)
	_, err := b.RichQuery("", &transport.TSRichQueryRequest{})
	assertTSFeatureDisabled(t, err)
}

func TestTSStub_DeleteSeries(t *testing.T) {
	b := newTSStubBinding(t)
	_, err := b.DeleteSeries("", &transport.TSDeleteRequest{})
	assertTSFeatureDisabled(t, err)
}

func TestTSStub_GetRetention(t *testing.T) {
	b := newTSStubBinding(t)
	_, err := b.GetRetention("", &transport.TSGetRetentionRequest{})
	assertTSFeatureDisabled(t, err)
}

func TestTSStub_SetRetention(t *testing.T) {
	b := newTSStubBinding(t)
	assertTSFeatureDisabled(t, b.SetRetention("", &transport.TSSetRetentionRequest{}))
}

func TestTSStub_ListMetrics(t *testing.T) {
	b := newTSStubBinding(t)
	_, err := b.ListMetrics("", &transport.TSListMetricsRequest{})
	assertTSFeatureDisabled(t, err)
}
