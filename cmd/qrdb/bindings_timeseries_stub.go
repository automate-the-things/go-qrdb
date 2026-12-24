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

package main

import (
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TimeSeriesBinding is a stub that returns FeatureDisabledError for all
// methods when the time-series feature is not compiled in.
type TimeSeriesBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewTimeSeriesBinding creates a new TimeSeriesBinding backed by the
// given connection.
func NewTimeSeriesBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *TimeSeriesBinding {
	return &TimeSeriesBinding{logger: log, conn: conn}
}

// Write returns a FeatureDisabledError.
func (b *TimeSeriesBinding) Write(_ string, _ *transport.TSDataPoint) error {
	return &FeatureDisabledError{Feature: "time-series"}
}

// WriteBatch returns a FeatureDisabledError.
func (b *TimeSeriesBinding) WriteBatch(_ string, _ []transport.TSDataPoint) error {
	return &FeatureDisabledError{Feature: "time-series"}
}

// Query returns a FeatureDisabledError.
func (b *TimeSeriesBinding) Query(_ string, _ *transport.TSQueryRequest) (*transport.TSQueryResponse, error) {
	return nil, &FeatureDisabledError{Feature: "time-series"}
}

// Aggregate returns a FeatureDisabledError.
func (b *TimeSeriesBinding) Aggregate(_ string, _ *transport.TSAggregateRequest) (*transport.TSAggregateResponse, error) {
	return nil, &FeatureDisabledError{Feature: "time-series"}
}

// WritePoint returns a FeatureDisabledError.
func (b *TimeSeriesBinding) WritePoint(_ string, _ *transport.TSDataPoint) error {
	return &FeatureDisabledError{Feature: "time-series"}
}

// RichQuery returns a FeatureDisabledError.
func (b *TimeSeriesBinding) RichQuery(_ string, _ *transport.TSRichQueryRequest) (*transport.TSRichQueryResponse, error) {
	return nil, &FeatureDisabledError{Feature: "time-series"}
}

// DeleteSeries returns a FeatureDisabledError.
func (b *TimeSeriesBinding) DeleteSeries(_ string, _ *transport.TSDeleteRequest) (*transport.TSDeleteResponse, error) {
	return nil, &FeatureDisabledError{Feature: "time-series"}
}

// GetRetention returns a FeatureDisabledError.
func (b *TimeSeriesBinding) GetRetention(_ string, _ *transport.TSGetRetentionRequest) (*transport.TSGetRetentionResponse, error) {
	return nil, &FeatureDisabledError{Feature: "time-series"}
}

// SetRetention returns a FeatureDisabledError.
func (b *TimeSeriesBinding) SetRetention(_ string, _ *transport.TSSetRetentionRequest) error {
	return &FeatureDisabledError{Feature: "time-series"}
}

// ListMetrics returns a FeatureDisabledError.
func (b *TimeSeriesBinding) ListMetrics(_ string, _ *transport.TSListMetricsRequest) (*transport.TSListMetricsResponse, error) {
	return nil, &FeatureDisabledError{Feature: "time-series"}
}
