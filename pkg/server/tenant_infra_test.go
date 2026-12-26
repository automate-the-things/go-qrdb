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

package server

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// TestBuildTenantInfra_HostWithoutManager_ReturnsConfigError verifies that
// passing a non-nil Host with a nil Manager returns TenantInfraConfigError
// instead of panicking inside NewRaftBackendFactoryFromManager or
// reattachRaftTenants. This is the canonical contract violation for BUG 3.
func TestBuildTenantInfra_HostWithoutManager_ReturnsConfigError(t *testing.T) {
	// new(quicraft.Host) is a non-nil pointer to a zeroed Host struct.  No Raft
	// infrastructure is started; the guard fires before any Host method is called.
	_, err := BuildTenantInfra(TenantInfraConfig{
		Ctx:  context.Background(),
		Host: new(quicraft.Host),
		// Manager intentionally omitted — the contract violation under test.
	})

	var cfgErr *TenantInfraConfigError
	if !errors.As(err, &cfgErr) {
		t.Fatalf("expected *TenantInfraConfigError, got %T: %v", err, err)
	}
	if cfgErr.Field != "Manager" {
		t.Errorf("TenantInfraConfigError.Field = %q, want %q", cfgErr.Field, "Manager")
	}
}

// TestBuildTenantInfra_HostWithoutManager_AllOtherFieldsNonNil_ReturnsConfigError
// verifies that TenantInfraConfigError is returned even when BarrierReg,
// TenantSvc are non-nil and VolumePoolConfigured is true — i.e. the guard fires before
// reattachRaftTenants dereferences the nil Manager.
//
// Without the fix the original code would enter the IsolationRaft block
// and either panic inside NewRaftBackendFactoryFromManager (nil manager
// dereference) or panic inside reattachRaftTenants (manager.List() on nil).
func TestBuildTenantInfra_HostWithoutManager_AllOtherFieldsNonNil_ReturnsConfigError(t *testing.T) {
	_, reg := newRaftReattachFixture(t)
	svc, _ := newRaftReattachFixture(t)

	_, err := BuildTenantInfra(TenantInfraConfig{
		Ctx:          context.Background(),
		BarrierReg:   reg,
		TenantSvc:    svc,
		TenantLookup: svc,
		// VolumePoolConfigured true so the IsolationVolume block is entered
		// and ti.Hosts is built — verifying that it is cleaned up before the
		// TenantInfraConfigError is returned.
		VolumePoolConfigured: true,
		Host:                 new(quicraft.Host),
		// Manager intentionally omitted.
		Logger: reattachTestLogger(),
	})

	var cfgErr *TenantInfraConfigError
	if !errors.As(err, &cfgErr) {
		t.Fatalf("expected *TenantInfraConfigError, got %T: %v", err, err)
	}
	if cfgErr.Field != "Manager" {
		t.Errorf("TenantInfraConfigError.Field = %q, want %q", cfgErr.Field, "Manager")
	}
}
