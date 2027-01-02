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

package protectiontest

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// TestNewReporter: the reporter answers with the reports the package states,
// and finds no other tenant and no other pool.
func TestNewReporter(t *testing.T) {
	reporter, sources := NewReporter(t)
	got, err := reporter.TenantStore(t.Context(), Tenant)
	if want := TenantReport(); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("tenant report = %+v, %v; want %+v", got, err, want)
	}
	got, err = reporter.VolumePool(t.Context(), Pool)
	if want := PoolReport(); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("pool report = %+v, %v; want %+v", got, err, want)
	}
	if sources.Reads() == 0 {
		t.Fatal("the sources counted no read")
	}

	if _, err := reporter.TenantStore(t.Context(), "absent"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("absent tenant: %v, want ErrTenantNotFound", err)
	}
	var noPool *volume.PoolNotFoundError
	if _, err := reporter.VolumePool(t.Context(), "absent"); !errors.As(err, &noPool) {
		t.Fatalf("absent pool: %v, want PoolNotFoundError", err)
	}
}

// TestLockable_OpensNothing: a report that opened a volume would fail.
func TestLockable_OpensNothing(t *testing.T) {
	if vol, err := (lockable{}).Open(t.Context(), volume.Spec{}); vol != nil || !errors.Is(err, errVolumeOpened) {
		t.Fatalf("Open = %v, %v; want errVolumeOpened", vol, err)
	}
}

// TestMiddleware: a member holds the granted permission in its own tenant
// only.
func TestMiddleware(t *testing.T) {
	mw := Middleware(permission.TenantBarrierStatus)
	check := func(ctx context.Context, perm permission.Permission) error {
		return mw.AuthorizeTenantBarrierSealedOp(ctx, Tenant, perm)
	}
	if err := check(Member(t.Context(), Tenant), permission.TenantBarrierStatus); err != nil {
		t.Fatalf("granted member refused: %v", err)
	}
	if err := check(Member(t.Context(), tenantid.System), permission.TenantBarrierStatus); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("member of another tenant: %v, want ErrUnauthorized", err)
	}
	if err := check(Member(t.Context(), Tenant), permission.TenantBarrierUnseal); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("ungranted permission: %v, want ErrUnauthorized", err)
	}
}
