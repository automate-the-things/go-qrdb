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
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestTenantRegistrationSetCmd_SendsModeToTenantService proves
// `qrdb tenant registration set` carries the mode to UpdateTenant as a
// registration-mode patch and prints the stored setting.
func TestTenantRegistrationSetCmd_SendsModeToTenantService(t *testing.T) {
	var gotID string
	var gotPatch tenant.TenantPatch
	svc := &mockTenantService{
		updateFn: func(_ context.Context, id string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
			gotID, gotPatch = id, patch
			now := time.Now()
			return &tenant.TenantInfo{ID: id, Name: "t", RegistrationMode: patch.RegistrationMode, CreatedAt: now, UpdatedAt: now}, nil
		},
	}
	out, err := executeTenantCmd(t, svc, "registration", "set", "tenant-001", "open")
	if err != nil {
		t.Fatalf("tenant registration set: %v", err)
	}
	if gotID != "tenant-001" || gotPatch.RegistrationMode != tenant.RegistrationModeOpen {
		t.Fatalf("UpdateTenant(%q, mode %q), want tenant-001 / open", gotID, gotPatch.RegistrationMode)
	}
	if !strings.Contains(out, "Mode:       open") {
		t.Fatalf("output %q does not show the open mode", out)
	}
}

// TestTenantRegistrationGetCmd_ShowsModeAndEffective proves `qrdb tenant
// registration get` prints the tenant's own and effective mode.
func TestTenantRegistrationGetCmd_ShowsModeAndEffective(t *testing.T) {
	svc := &mockTenantService{
		getFn: func(_ context.Context, id string) (*tenant.TenantInfo, error) {
			now := time.Now()
			return &tenant.TenantInfo{ID: id, Name: "t", RegistrationMode: tenant.RegistrationModeOpen, CreatedAt: now, UpdatedAt: now}, nil
		},
	}
	out, err := executeTenantCmd(t, svc, "registration", "get", "tenant-001")
	if err != nil {
		t.Fatalf("tenant registration get: %v", err)
	}
	for _, want := range []string{"Tenant:     tenant-001", "Mode:       open", "Effective:  open"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output %q lacks %q", out, want)
		}
	}
}

// TestTenantRegistrationSetCmd_RejectsUnknownMode proves an unknown mode is
// refused, not stored.
func TestTenantRegistrationSetCmd_RejectsUnknownMode(t *testing.T) {
	called := false
	svc := &mockTenantService{
		updateFn: func(_ context.Context, id string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
			called = true
			return &tenant.TenantInfo{ID: id}, nil
		},
	}
	if _, err := executeTenantCmd(t, svc, "registration", "set", "tenant-001", "public"); err == nil {
		t.Fatal("tenant registration set accepted mode \"public\"")
	}
	if called {
		t.Fatal("an unknown mode reached UpdateTenant")
	}
}
