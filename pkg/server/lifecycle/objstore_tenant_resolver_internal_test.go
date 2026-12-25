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
	"io"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// objstoreTenantStub answers GetTenant with one isolation for every tenant.
type objstoreTenantStub struct {
	tenant.TenantServicer
	iso tenant.IsolationType
}

func (s objstoreTenantStub) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: tenantID, IsolationType: s.iso}, nil
}

// An opener built without a tenant key resolver cannot tell a barrier
// tenant from a node-key one: it refuses every non-system tenant's store
// before creating anything, and still serves the system tenant.
func TestDatabaseObjstore_NoResolverRefusesTenantStore(t *testing.T) {
	node := atrest.New(newObjstoreLSMBarrier(t, false))
	nodeDir := t.TempDir()
	o := NewDatabaseObjstoreOpener(nodeDir, qrdbconfig.StorageConfig{}, func() *atrest.Encryptor { return node })

	s := dbObjstoreStore(t, dbObjstoreName)
	_, err := o.Open(s)
	var keyErr *ObjstoreTenantKeyError
	if !errors.As(err, &keyErr) || keyErr.TenantID != dbObjstoreTenant || !errors.Is(err, errObjstoreTenantResolverMissing) {
		t.Fatalf("err = %v; want *ObjstoreTenantKeyError (no resolver) for %s", err, dbObjstoreTenant)
	}
	assertNothingCreated(t, nodeDir, s)

	sys := dbObjstoreStore(t, dbObjstoreName)
	sys.TenantID = tenantid.System
	stg, err := o.Open(sys)
	if err != nil {
		t.Fatalf("system tenant open: %v", err)
	}
	_ = stg.Close()
}

// NewNodeObjstoreTenantEncryptor reads the service node and the barrier
// registry at each open: while either is missing a barrier tenant's store is
// refused (nothing created); once both exist it is sealed under the tenant
// key, which the node key alone cannot read.
func TestNodeObjstoreTenantEncryptor_LateBound(t *testing.T) {
	const n = 10
	ctx := context.Background()
	nodeEnc := atrest.New(newObjstoreLSMBarrier(t, false))

	reg, err := seal.NewBarrierRegistry(slog.New(slog.NewTextHandler(io.Discard, nil)), newObjstoreLSMBarrier(t, false))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(objstoreLSMPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	tb, err := reg.RegisterTenant(ctx, dbObjstoreTenant, seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
	if err != nil {
		t.Fatalf("RegisterTenant: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(objstoreLSMPassphrase))
	if err := tb.Initialize(ctx, creds); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if tb.IsSealed() {
		if err := tb.Unseal(ctx, creds); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
	}

	var svcNode atomic.Pointer[Node]
	var barriers atomic.Pointer[seal.BarrierRegistry]
	nodeDir := t.TempDir()
	o := NewDatabaseObjstoreOpener(nodeDir, qrdbconfig.StorageConfig{}, func() *atrest.Encryptor { return nodeEnc },
		WithObjstoreTenantEncryptor(NewNodeObjstoreTenantEncryptor(nodeDir, svcNode.Load, barriers.Load)))
	s := dbObjstoreStore(t, dbObjstoreName)

	refused := func(stage string) {
		t.Helper()
		_, err := o.Open(s)
		var keyErr *ObjstoreTenantKeyError
		if !errors.As(err, &keyErr) || keyErr.TenantID != dbObjstoreTenant {
			t.Fatalf("%s: err = %v; want *ObjstoreTenantKeyError", stage, err)
		}
		assertNothingCreated(t, nodeDir, s)
	}
	refused("no service node")
	svcNode.Store(&Node{Tenant: objstoreTenantStub{iso: tenant.IsolationBarrier}})
	refused("no barrier registry")
	barriers.Store(reg)

	writeDBObjstore(t, openDBObjstore(t, o, s), n)

	nodeOnly := NewDatabaseObjstoreOpener(nodeDir, qrdbconfig.StorageConfig{}, func() *atrest.Encryptor { return nodeEnc },
		nodeKeyTenantEncryptor(nodeDir))
	if stg, err := nodeOnly.Open(s); err == nil {
		v, getErr := stg.Get(objstoreLSMKey(0))
		_ = stg.Close()
		if getErr == nil && string(v) == objstoreLSMValue(0) {
			t.Fatal("a barrier tenant's objstore database opened and read under the node key alone")
		}
	}

	reopened := openDBObjstore(t, o, s)
	defer func() { _ = reopened.Close() }()
	readBackDBObjstore(t, reopened, n)
}
