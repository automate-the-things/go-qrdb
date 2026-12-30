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

package quic

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// TestWithPINBackend_RawBackendIsThrottled: a raw backend handed straight to
// this transport's WithPINBackend is decorated with the SO PIN lockout, so
// the SO PIN checks its handlers make are still throttled.
func TestWithPINBackend_RawBackendIsThrottled(t *testing.T) {
	srv := NewServer(nil, nil, "127.0.0.1:0", WithPINBackend(pintest.NewSOPINBackend(t)))
	pintest.RequireThrottled(t, srv.pinBackend)
}

// mockPINBackend is a pin.PINBackend whose every operation succeeds.
type mockPINBackend struct{}

var _ pin.PINBackend = (*mockPINBackend)(nil)

func (m *mockPINBackend) Strategy() pin.StrategyID                                   { return pin.StrategySoftware }
func (m *mockPINBackend) SetSOPIN(_ context.Context, _, _ *secure.Secret) error      { return nil }
func (m *mockPINBackend) SetUserPIN(_ context.Context, _, _ *secure.Secret) error    { return nil }
func (m *mockPINBackend) ChangeSOPIN(_ context.Context, _, _ *secure.Secret) error   { return nil }
func (m *mockPINBackend) ChangeUserPIN(_ context.Context, _, _ *secure.Secret) error { return nil }
func (m *mockPINBackend) VerifySOPIN(_ context.Context, _ *secure.Secret) error      { return nil }
func (m *mockPINBackend) VerifyUserPIN(_ context.Context, _ *secure.Secret) error    { return nil }
func (m *mockPINBackend) SOPINSet() bool                                             { return false }
func (m *mockPINBackend) UserPINSet() bool                                           { return false }
func (m *mockPINBackend) ClearPINs() error                                           { return nil }
func (m *mockPINBackend) IsInitialized() bool                                        { return true }
func (m *mockPINBackend) GetLockoutStatus() *pin.LockoutStatus                       { return &pin.LockoutStatus{} }
func (m *mockPINBackend) ResetLockout(_ context.Context, _ *secure.Secret) error     { return nil }
