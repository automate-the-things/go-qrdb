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

package ceremony

import "context"

// Compile-time interface check.
var _ ThresholdInitializer = (*NoopThresholdInitializer)(nil)

// NoopThresholdInitializer is a placeholder implementation that reports
// itself as unavailable and returns ErrThresholdNotSupported for all
// threshold operations. It is useful as a default or fallback.
type NoopThresholdInitializer struct{}

// VendorName returns "noop".
func (n *NoopThresholdInitializer) VendorName() string {
	return "noop"
}

// Available always returns false, indicating that no hardware is present.
func (n *NoopThresholdInitializer) Available() bool {
	return false
}

// InitializeThreshold returns ErrThresholdNotSupported.
func (n *NoopThresholdInitializer) InitializeThreshold(_ context.Context, _ *ThresholdOptions) error {
	return ErrThresholdNotSupported
}

// ImportShare returns ErrThresholdNotSupported.
func (n *NoopThresholdInitializer) ImportShare(_ context.Context, _ []byte) error {
	return ErrThresholdNotSupported
}

// ThresholdStatus returns ErrThresholdNotSupported.
func (n *NoopThresholdInitializer) ThresholdStatus(_ context.Context) (*ThresholdStatus, error) {
	return nil, ErrThresholdNotSupported
}
