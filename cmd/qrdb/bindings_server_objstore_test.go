//go:build qrdb_embedded && !integration

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const embeddedObjstorePass = "embedded-objstore-pass"

// embeddedObjstoreTenants answers GetTenant with one isolation.
type embeddedObjstoreTenants struct {
	tenant.TenantServicer
	iso tenant.IsolationType
}

func (s embeddedObjstoreTenants) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: tenantID, IsolationType: s.iso}, nil
}

func embeddedObjstoreSystemBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(embeddedObjstorePass))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	b, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)),
		seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "embedded-objstore-root", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(embeddedObjstorePass))
	if err := b.Initialize(ctx, creds); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if b.IsSealed() {
		if err := b.Unseal(ctx, creds); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
	}
	return b
}

// The GUI server's objstore opener seals a barrier tenant's database under
// the tenant key from the embedded registry; before the service node exists
// it refuses, and the node key alone cannot read what it wrote.
func TestEmbeddedObjstoreOpener_BarrierTenantUnderTenantKey(t *testing.T) {
	ctx := context.Background()
	const tenantID = "tenant-gui-objstore"
	system := embeddedObjstoreSystemBarrier(t)
	nodeEnc := atrest.New(system)
	reg, err := seal.NewBarrierRegistry(slog.New(slog.NewTextHandler(io.Discard, nil)), system)
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(embeddedObjstorePass))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	tb, err := reg.RegisterTenant(ctx, tenantID, seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
	if err != nil {
		t.Fatalf("RegisterTenant: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(embeddedObjstorePass))
	if err := tb.Initialize(ctx, creds); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if tb.IsSealed() {
		if err := tb.Unseal(ctx, creds); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
	}

	dataDir := t.TempDir()
	var svcNode atomic.Pointer[lifecycle.Node]
	o := embeddedObjstoreOpener(dataDir, nodeEnc, svcNode.Load, reg)
	s := database.ObjstoreStore{TenantID: tenantID, Name: "orders", DataDir: filepath.Join(t.TempDir(), "orders")}

	var keyErr *lifecycle.ObjstoreTenantKeyError
	if _, err := o.Open(s); !errors.As(err, &keyErr) {
		t.Fatalf("open before the service node: err = %v; want *ObjstoreTenantKeyError", err)
	}
	svcNode.Store(&lifecycle.Node{Tenant: embeddedObjstoreTenants{iso: tenant.IsolationBarrier}})

	const n = 5
	key := func(i int) []byte { return []byte(fmt.Sprintf("gui-objstore-key-%02d", i)) }
	val := func(i int) string { return fmt.Sprintf("GUI_OBJSTORE_VALUE#%02d", i) }
	stg, err := o.Open(s)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := 0; i < n; i++ {
		if err := stg.Set(key(i), []byte(val(i))); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	if f, ok := stg.(interface{ Flush() error }); ok {
		if err := f.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The node key alone (a node-key placement for the same tenant) cannot read it.
	nodeOnly := embeddedObjstoreOpener(dataDir, nodeEnc, func() *lifecycle.Node {
		return &lifecycle.Node{Tenant: embeddedObjstoreTenants{iso: tenant.IsolationPrefix}}
	}, reg)
	if other, err := nodeOnly.Open(s); err == nil {
		v, getErr := other.Get(key(0))
		_ = other.Close()
		if getErr == nil && string(v) == val(0) {
			t.Fatal("a barrier tenant's objstore database read under the node key alone")
		}
	}

	reopened, err := o.Open(s)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for i := 0; i < n; i++ {
		v, err := reopened.Get(key(i))
		if err != nil || string(v) != val(i) {
			t.Fatalf("Get %d = %q, %v; want %q", i, v, err, val(i))
		}
	}
}
