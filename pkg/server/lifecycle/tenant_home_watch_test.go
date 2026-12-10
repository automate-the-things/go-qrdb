// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TenantHomes is the home-store source the tenant resolver hands a home
// group's watch service out of.
var _ tenant.HomeWatchSource = (*TenantHomes)(nil)

func TestTenantHomes_HomeWatch_IsTheHomeBundlesWatch(t *testing.T) {
	ctx := context.Background()
	bundle := homeBundle(func() error { return nil })
	bundle.Watch = service.NewWatchService(watch.NewHub())
	svcs := &fakeHomeServices{svcs: bundle}
	h := newTestTenantHomes(svcs, &fakeHomeProvisioner{})

	w, err := h.HomeWatch(ctx, "vault")
	if err != nil {
		t.Fatalf("HomeWatch: %v", err)
	}
	if w != bundle.Watch {
		t.Fatalf("HomeWatch = %v, want the home bundle's watch service", w)
	}
	if len(svcs.dbs) != 1 || svcs.dbs[0] != database.TenantHomeName {
		t.Fatalf("services asked for databases %v, want [%s]", svcs.dbs, database.TenantHomeName)
	}
}

func TestTenantHomes_HomeWatch_Errors(t *testing.T) {
	ctx := context.Background()

	t.Run("services fail", func(t *testing.T) {
		h := newTestTenantHomes(&fakeHomeServices{err: seal.ErrSealed}, &fakeHomeProvisioner{})
		if _, err := h.HomeWatch(ctx, "vault"); !errors.Is(err, seal.ErrSealed) {
			t.Fatalf("err = %v, want seal.ErrSealed", err)
		}
	})

	t.Run("catching-up replica", func(t *testing.T) {
		bundle := homeBundle(func() error { return nil })
		bundle.ShardID = 42
		bundle.Watch = service.NewWatchService(watch.NewHub())
		h := newTestTenantHomes(&fakeHomeServices{svcs: bundle, joining: map[uint64]bool{42: true}}, &fakeHomeProvisioner{})
		_, err := h.HomeWatch(ctx, "vault")
		var catchingUp *TenantHomeCatchingUpError
		if !errors.As(err, &catchingUp) || catchingUp.TenantID != "vault" {
			t.Fatalf("err = %v, want *TenantHomeCatchingUpError for vault", err)
		}
	})

	t.Run("bundle without a watch service", func(t *testing.T) {
		h := newTestTenantHomes(&fakeHomeServices{svcs: &server.DatabaseServices{}}, &fakeHomeProvisioner{})
		if _, err := h.HomeWatch(ctx, "vault"); !errors.Is(err, tenant.ErrHomeWatchUnsupported) {
			t.Fatalf("err = %v, want tenant.ErrHomeWatchUnsupported", err)
		}
	})
}
