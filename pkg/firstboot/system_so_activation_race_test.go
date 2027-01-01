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

package firstboot

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// An administrator disabling the pending SO between enrollment's snapshot
// and its activation write must not be reinstated by the activation.
func TestActivateSystemSO_DisableBeforeActivationIsNotReinstated(t *testing.T) {
	so := &user.User{ID: 9, TenantID: "system", Username: "so", Lifecycle: user.LifecyclePending}
	users, deps := committingFixture(so, func(u *user.User) {
		u.Lifecycle = user.LifecycleDisabled
	})
	snapshot := *so
	if err := activateSystemSO(context.Background(), deps, &snapshot); err == nil {
		t.Fatal("activateSystemSO reinstated an account disabled during enrollment")
	}
	if got := users.byName["so"].Lifecycle; got != user.LifecycleDisabled {
		t.Fatalf("lifecycle = %q, want %q", got, user.LifecycleDisabled)
	}
}

// A peer that completed the same enrollment and activated the SO first
// leaves nothing to do: the activation is not a failure.
func TestActivateSystemSO_PeerActivationIsTolerated(t *testing.T) {
	so := &user.User{ID: 9, TenantID: "system", Username: "so", Lifecycle: user.LifecyclePending}
	users, deps := committingFixture(so, func(u *user.User) {
		u.Lifecycle = user.LifecycleActive
	})
	snapshot := *so
	if err := activateSystemSO(context.Background(), deps, &snapshot); err != nil {
		t.Fatalf("activateSystemSO after a peer's activation: %v", err)
	}
	if got := users.byName["so"].Lifecycle; got != user.LifecycleActive {
		t.Fatalf("lifecycle = %q, want %q", got, user.LifecycleActive)
	}
}
