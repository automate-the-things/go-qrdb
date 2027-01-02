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

package tenanttest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestFirstAdmin_IsABinderThatSucceeds(t *testing.T) {
	binder := tenant.FirstAdminOf(FirstAdmin())
	if binder == nil {
		t.Fatal("FirstAdmin() names no binder")
	}
	if err := binder.BindFirstAdmin(context.Background(), &tenant.TenantInfo{ID: "acme"}); err != nil {
		t.Fatalf("BindFirstAdmin = %v, want nil", err)
	}
}

func TestBind_NoBinderRefused(t *testing.T) {
	info := &tenant.TenantInfo{ID: "acme"}
	got, err := Bind(context.Background(), info, nil)
	var required *tenant.FirstAdminRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("Bind = %v, want *FirstAdminRequiredError", err)
	}
	if required.TenantID != "acme" {
		t.Errorf("TenantID = %q, want acme", required.TenantID)
	}
	if got != nil {
		t.Errorf("Bind returned %v with the refusal, want nil", got)
	}
}

func TestBind_InternalNonReservedNoBinderRefused(t *testing.T) {
	_, err := Bind(tenant.WithInternalCall(context.Background()), &tenant.TenantInfo{ID: "acme"}, nil)
	var required *tenant.FirstAdminRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("Bind = %v, want *FirstAdminRequiredError", err)
	}
}

func TestBind_ExemptCreateNeedsNoBinder(t *testing.T) {
	info := &tenant.TenantInfo{ID: "system"}
	got, err := Bind(tenant.WithInternalCall(context.Background()), info, nil)
	if err != nil {
		t.Fatalf("Bind = %v, want nil for the internal create of a reserved tenant", err)
	}
	if got != info {
		t.Errorf("Bind returned %v, want the created info", got)
	}
}

func TestBind_RunsTheBinderOnTheTenant(t *testing.T) {
	info := &tenant.TenantInfo{ID: "acme"}
	var boundTo string
	var boundInfo *tenant.TenantInfo
	binder := tenant.FirstAdminBinderFunc(func(ctx context.Context, i *tenant.TenantInfo) error {
		boundTo, _ = tenant.IDFromContext(ctx)
		boundInfo = i
		return nil
	})
	undone := false
	got, err := Bind(context.Background(), info, func(context.Context, string) error {
		undone = true
		return nil
	}, tenant.WithFirstAdmin(binder))
	if err != nil {
		t.Fatalf("Bind = %v, want nil", err)
	}
	if got != info || boundInfo != info {
		t.Errorf("Bind returned %v, binder saw %v; want both the created info", got, boundInfo)
	}
	if boundTo != "acme" {
		t.Errorf("binder ran on tenant %q, want acme", boundTo)
	}
	if undone {
		t.Error("a successful bind undid the create")
	}
}

func TestBind_HeldCreateEndsSuspended(t *testing.T) {
	info := &tenant.TenantInfo{ID: "acme"}
	got, err := Bind(context.Background(), info, nil, FirstAdmin(), tenant.WithCreateSuspended())
	if err != nil {
		t.Fatalf("Bind = %v, want nil", err)
	}
	if got != info || got.Status != tenant.StatusSuspended {
		t.Errorf("Bind returned %+v, want the created info, suspended", got)
	}
}

func TestBind_HeldCreateNeedsABinder(t *testing.T) {
	for id, ctx := range map[string]context.Context{
		"acme":   context.Background(),
		"system": tenant.WithInternalCall(context.Background()),
	} {
		got, err := Bind(ctx, &tenant.TenantInfo{ID: id}, nil, tenant.WithCreateSuspended())
		var needs *tenant.CreateSuspendedNeedsFirstAdminError
		if !errors.As(err, &needs) {
			t.Fatalf("Bind(%s) = %v, want *CreateSuspendedNeedsFirstAdminError", id, err)
		}
		if needs.TenantID != id || got != nil {
			t.Errorf("Bind(%s) = %v, %+v; want nil and the refused id", id, got, needs)
		}
	}
}

func TestBind_BinderFailureUndoes(t *testing.T) {
	cause := errors.New("bind failed")
	undoCause := errors.New("undo failed")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var undoneID string
	var undoCtxErr error
	_, err := Bind(ctx, &tenant.TenantInfo{ID: "acme"}, func(uctx context.Context, id string) error {
		undoneID = id
		undoCtxErr = uctx.Err()
		return undoCause
	}, tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(context.Context, *tenant.TenantInfo) error {
		return cause
	})))
	var bindErr *tenant.FirstAdminBindError
	if !errors.As(err, &bindErr) {
		t.Fatalf("Bind = %v, want *FirstAdminBindError", err)
	}
	if bindErr.TenantID != "acme" || !errors.Is(bindErr.Cause, cause) || !errors.Is(bindErr.UndoErr, undoCause) {
		t.Errorf("FirstAdminBindError = %+v, want acme, the bind cause and the undo error", bindErr)
	}
	if undoneID != "acme" {
		t.Errorf("undo ran for %q, want acme", undoneID)
	}
	if undoCtxErr != nil {
		t.Errorf("undo context error = %v, want the undo detached from the caller's cancel", undoCtxErr)
	}
}

func TestBind_BinderFailureWithoutUndo(t *testing.T) {
	cause := errors.New("bind failed")
	_, err := Bind(context.Background(), &tenant.TenantInfo{ID: "acme"}, nil,
		tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(context.Context, *tenant.TenantInfo) error {
			return cause
		})))
	var bindErr *tenant.FirstAdminBindError
	if !errors.As(err, &bindErr) {
		t.Fatalf("Bind = %v, want *FirstAdminBindError", err)
	}
	if !errors.Is(bindErr.Cause, cause) || bindErr.UndoErr != nil {
		t.Errorf("FirstAdminBindError = %+v, want the cause and no undo error", bindErr)
	}
}
