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
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SealBinding is a stub when embedded server support is not compiled
// in (built without the qrdb_embedded tag).
type SealBinding struct{}

// NewSealBinding creates a stub SealBinding.
func NewSealBinding(_ *sdk.ConcreteLogger, _ *EmbeddedServerBinding, _ *ConnectionBinding) *SealBinding {
	return &SealBinding{}
}

// SetConfigBinding is a no-op for the stub.
func (b *SealBinding) SetConfigBinding(_ *ConfigBinding) {}

// Initialize returns a FeatureDisabledError.
func (b *SealBinding) Initialize(_ string) error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// InitializeShamir returns a FeatureDisabledError.
func (b *SealBinding) InitializeShamir(_, _ int, _ string) (*BootstrapResult, error) {
	return nil, &FeatureDisabledError{Feature: "embedded"}
}

// Unseal returns a FeatureDisabledError.
func (b *SealBinding) Unseal(_ string) (*UnsealProgress, error) {
	return nil, &FeatureDisabledError{Feature: "embedded"}
}

// ChangePassphrase returns a FeatureDisabledError.
func (b *SealBinding) ChangePassphrase(_, _, _ string) error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// Seal returns a FeatureDisabledError.
func (b *SealBinding) Seal(_ string) error {
	return &FeatureDisabledError{Feature: "embedded"}
}

// ClusterUnseal returns a FeatureDisabledError.
func (b *SealBinding) ClusterUnseal() (*transport.ClusterSeal, error) {
	return nil, &FeatureDisabledError{Feature: "embedded"}
}

// Status returns a FeatureDisabledError.
func (b *SealBinding) Status() (*SealStatus, error) {
	return nil, &FeatureDisabledError{Feature: "embedded"}
}

// EnableEncryption returns a FeatureDisabledError.
func (b *SealBinding) EnableEncryption(_ *transport.BarrierEnableEncryptionRequest) (*EnableEncryptionResult, error) {
	return nil, &FeatureDisabledError{Feature: "embedded"}
}

// GenerateRecoveryKeys is a stub that returns FeatureDisabledError.
func (b *SealBinding) GenerateRecoveryKeys(_ int, _, _ string) (*transport.BarrierRecoveryKeysResponse, error) {
	return nil, &FeatureDisabledError{Feature: "embedded"}
}

// RecoveryStatus is a stub that returns FeatureDisabledError.
func (b *SealBinding) RecoveryStatus() (*transport.BarrierHasRecoveryKeysResponse, error) {
	return nil, &FeatureDisabledError{Feature: "embedded"}
}

// DeleteRecoveryKeys is a stub that returns FeatureDisabledError.
func (b *SealBinding) DeleteRecoveryKeys(_ string) error {
	return &FeatureDisabledError{Feature: "embedded"}
}
