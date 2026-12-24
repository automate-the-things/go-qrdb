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
