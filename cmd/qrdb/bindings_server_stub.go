//go:build !qrdb_embedded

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
	"context"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// EmbeddedServerBinding is a stub when embedded server support is not
// compiled in (built without the qrdb_embedded tag).
type EmbeddedServerBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewEmbeddedServerBinding creates a stub EmbeddedServerBinding.
func NewEmbeddedServerBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding, _ *SQLBinding) *EmbeddedServerBinding {
	return &EmbeddedServerBinding{logger: log, conn: conn}
}

// startup is a no-op for the stub.
func (b *EmbeddedServerBinding) startup(_ context.Context) {}

// shutdown is a no-op for the stub.
func (b *EmbeddedServerBinding) shutdown(_ context.Context) {}

// IsEmbedded always returns false when embedded is not compiled in.
func (b *EmbeddedServerBinding) IsEmbedded() bool { return false }

// HasSavedConfig always returns false when embedded is not compiled in.
func (b *EmbeddedServerBinding) HasSavedConfig() bool { return false }

// StartEmbedded returns a FeatureDisabledError.
func (b *EmbeddedServerBinding) StartEmbedded(_ *EmbeddedConfig) error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// StopEmbedded returns a FeatureDisabledError.
func (b *EmbeddedServerBinding) StopEmbedded() error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// metricsText returns a FeatureDisabledError: this build has no embedded
// server whose registries it could gather.
func (b *EmbeddedServerBinding) metricsText() (string, error) {
	return "", &FeatureDisabledError{Feature: "embedded"}
}

// RestoreEmbedded returns a FeatureDisabledError.
func (b *EmbeddedServerBinding) RestoreEmbedded() error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// SavedConfig returns a FeatureDisabledError.
func (b *EmbeddedServerBinding) SavedConfig() (*EmbeddedConfig, error) {
	return nil, &FeatureDisabledError{Feature: "embedded"}
}

// ClearSavedConfig returns a FeatureDisabledError.
func (b *EmbeddedServerBinding) ClearSavedConfig() error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// Registry returns nil when embedded is not compiled in.
func (b *EmbeddedServerBinding) Registry() *DatabaseInstanceRegistry { return nil }

// DatabaseInstanceRegistry is a stub when embedded server support is
// not compiled in.
type DatabaseInstanceRegistry struct{}

// NewDatabaseInstanceRegistry creates a stub registry.
func NewDatabaseInstanceRegistry(_ *sdk.ConcreteLogger) *DatabaseInstanceRegistry {
	return &DatabaseInstanceRegistry{}
}

// Register returns a FeatureDisabledError.
func (r *DatabaseInstanceRegistry) Register(_ string, _ any) error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// Stop returns a FeatureDisabledError.
func (r *DatabaseInstanceRegistry) Stop(_ string) error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// StopAll returns a FeatureDisabledError.
func (r *DatabaseInstanceRegistry) StopAll() error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// Count returns zero when embedded is not compiled in.
func (r *DatabaseInstanceRegistry) Count() int64 { return 0 }

// Names returns nil when embedded is not compiled in.
func (r *DatabaseInstanceRegistry) Names() []string { return nil }
