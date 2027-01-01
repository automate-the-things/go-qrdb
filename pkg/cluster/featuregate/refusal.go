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

package featuregate

import "github.com/jeremyhahn/go-qrdb/pkg/feature"

// Structured-refusal reasons of the feature gate's refusals. Every transport
// carries the reason and its metadata beside the message, so a remote client
// rebuilds the typed error and matches it with errors.As, as an in-process
// caller does.
const (
	// ReasonWithdrawActivated is the reason of a *WithdrawActivatedError.
	ReasonWithdrawActivated = "FEATURE_WITHDRAW_ACTIVATED"
	// ReasonUnknownFeature is the reason of an *UnknownFeatureError.
	ReasonUnknownFeature = "FEATURE_UNKNOWN"
	// ReasonUnsupportedFeature is the reason of an *UnsupportedFeatureError.
	ReasonUnsupportedFeature = "FEATURE_UNSUPPORTED"
)

// refusalKeyFeature is the refusal metadata key of the feature named.
const refusalKeyFeature = "feature"

// Metadata encodes e as structured-refusal metadata.
func (e *WithdrawActivatedError) Metadata() map[string]string {
	return map[string]string{refusalKeyFeature: string(e.Feature)}
}

// WithdrawActivatedFromMetadata rebuilds the *WithdrawActivatedError
// Metadata encoded.
func WithdrawActivatedFromMetadata(md map[string]string) *WithdrawActivatedError {
	return &WithdrawActivatedError{Feature: feature.Feature(md[refusalKeyFeature])}
}

// Metadata encodes e as structured-refusal metadata.
func (e *UnknownFeatureError) Metadata() map[string]string {
	return map[string]string{refusalKeyFeature: string(e.Feature)}
}

// UnknownFeatureFromMetadata rebuilds the *UnknownFeatureError Metadata
// encoded.
func UnknownFeatureFromMetadata(md map[string]string) *UnknownFeatureError {
	return &UnknownFeatureError{Feature: feature.Feature(md[refusalKeyFeature])}
}

// Metadata encodes e as structured-refusal metadata.
func (e *UnsupportedFeatureError) Metadata() map[string]string {
	return map[string]string{refusalKeyFeature: string(e.Feature)}
}

// UnsupportedFeatureFromMetadata rebuilds the *UnsupportedFeatureError
// Metadata encoded.
func UnsupportedFeatureFromMetadata(md map[string]string) *UnsupportedFeatureError {
	return &UnsupportedFeatureError{Feature: feature.Feature(md[refusalKeyFeature])}
}
