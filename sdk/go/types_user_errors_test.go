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

package sdk

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// nonActivatingServicer exposes only the UserServicer method set of a real
// store, so it is not a user.PendingActivator.
type nonActivatingServicer struct {
	UserServicer
}

// TestSDK_AccountNotPendingErrorMatchesActivationRefusal proves a consumer
// classifies the refusal a real store returns for a non-pending account
// through the SDK alias, after the error has been wrapped.
func TestSDK_AccountNotPendingErrorMatchesActivationRefusal(t *testing.T) {
	ctx := context.Background()
	svc := newServicerForNotFound(t)
	active, err := svc.CreateUser(ctx, &user.CreateUserRequest{Username: "active", TenantID: "acme", WithoutEmailLoginKey: true})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	_, refusal := user.ActivatePendingOn(ctx, svc, active.ID)
	if refusal == nil {
		t.Fatal("ActivatePendingOn on an active account succeeded; want a refusal")
	}
	wrapped := fmt.Errorf("activate invitee: %w", refusal)

	var notPending *AccountNotPendingError
	if !errors.As(wrapped, &notPending) {
		t.Fatalf("errors.As(%v, *sdk.AccountNotPendingError) = false", wrapped)
	}
	if notPending.ID != active.ID {
		t.Fatalf("AccountNotPendingError.ID = %d, want %d", notPending.ID, active.ID)
	}
	if notPending.Lifecycle != string(LifecycleActive) {
		t.Fatalf("AccountNotPendingError.Lifecycle = %q, want %q", notPending.Lifecycle, LifecycleActive)
	}
}

// TestSDK_ErrActivationUnsupportedMatchesNonActivatingService proves the SDK
// sentinel keeps the pkg/user identity, so errors.Is matches the refusal for
// a user service that cannot activate, after wrapping.
func TestSDK_ErrActivationUnsupportedMatchesNonActivatingService(t *testing.T) {
	ctx := context.Background()
	svc := newServicerForNotFound(t)
	pending, err := svc.CreateUser(ctx, &user.CreateUserRequest{Username: "invitee", TenantID: "acme", WithoutEmailLoginKey: true, Pending: true})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	_, refusal := user.ActivatePendingOn(ctx, nonActivatingServicer{svc}, pending.ID)
	if refusal == nil {
		t.Fatal("ActivatePendingOn on a non-activating service succeeded; want a refusal")
	}
	wrapped := fmt.Errorf("activate invitee: %w", refusal)

	if !errors.Is(wrapped, ErrActivationUnsupported) {
		t.Fatalf("errors.Is(%v, sdk.ErrActivationUnsupported) = false", wrapped)
	}
	if ErrActivationUnsupported != user.ErrActivationUnsupported {
		t.Fatal("sdk.ErrActivationUnsupported is not the pkg/user sentinel")
	}
}
