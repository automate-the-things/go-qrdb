// Copyright 2025 Jeremy Hahn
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

package lifecycle

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/homestorage"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// blockHome puts a regular file at path, where a home's directory belongs,
// so the home cannot be opened or read there.
func blockHome(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(path, []byte("not a directory"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

// TestHomeServicesHolder_LendsTheOpenHomesEngines: the engines lent are
// those of the tenant's own home, all of them, and the home counts one
// operation until release runs, so a seal waits for the borrower.
func TestHomeServicesHolder_LendsTheOpenHomesEngines(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	h := openHome(t, f.homes, f.addTenant(t, "acme"))

	svcs, release, err := homeServicesHolder{f.homes}.OpenHomeServices(ctx, "acme")
	if err != nil {
		t.Fatalf("OpenHomeServices: %v", err)
	}
	defer release()
	want := h.Services()
	if svcs.KV != want.KV || svcs.MVCC != want.MVCC || svcs.Transaction != want.Transaction ||
		svcs.Lease != want.Lease || svcs.Watch != want.Watch {
		t.Fatal("the lent engines are not those of the tenant's open home")
	}
	if err := svcs.KV.Put(ctx, "lock/1", []byte("held")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if v, err := h.Store().Get(ctx, "lock/1"); err != nil || string(v) != "held" {
		t.Fatalf("home store Get = %q, %v; want the record the lent engine wrote", v, err)
	}

	inflight := func() int {
		h.gateMu.Lock()
		defer h.gateMu.Unlock()
		return h.inflight
	}
	if n := inflight(); n != 1 {
		t.Fatalf("operations counted while the engines are lent = %d; want 1", n)
	}
	release()
	if n := inflight(); n != 0 {
		t.Fatalf("operations counted after release = %d; want 0", n)
	}
}

// TestHomeServicesHolder_Refuses: no engines and no release are returned for
// a tenant that is not registered, one whose barrier is sealed, one whose
// home cannot be opened, or once the node's homes are closed.
func TestHomeServicesHolder_Refuses(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, f *homeFixture)
		check func(err error) bool
	}{
		{"unregistered tenant", func(*testing.T, *homeFixture) {}, func(err error) bool {
			return errors.Is(err, seal.ErrTenantNotFound)
		}},
		{"sealed barrier", func(t *testing.T, f *homeFixture) {
			f.addTenant(t, "acme")
			if err := f.reg.SealTenant("acme"); err != nil {
				t.Fatalf("SealTenant: %v", err)
			}
		}, func(err error) bool { return errors.Is(err, seal.ErrSealed) }},
		{"home that cannot be opened", func(t *testing.T, f *homeFixture) {
			f.addTenant(t, "acme")
			blockHome(t, f.homes.HomeDir("acme"))
		}, func(err error) bool {
			var he *LocalTenantHomeError
			return errors.As(err, &he) && he.TenantID == "acme"
		}},
		{"closed node", func(t *testing.T, f *homeFixture) {
			f.addTenant(t, "acme")
			if err := f.homes.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}, func(err error) bool { return errors.Is(err, ErrLocalHomesClosed) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := encryptedHomeFixture(t)
			tc.setup(t, f)
			svcs, release, err := homeServicesHolder{f.homes}.OpenHomeServices(context.Background(), "acme")
			if !tc.check(err) {
				t.Fatalf("OpenHomeServices = %v; not the expected refusal", err)
			}
			if svcs != nil || release != nil {
				t.Fatal("a refused open returned engines or a release")
			}
			if f.homeIsOpen("acme") {
				t.Fatal("a refused open left the home open")
			}
		})
	}
}

// holderRecordingGate is a home gate that also runs encryption migrations:
// it admits every operation and records the holder it is given.
type holderRecordingGate struct{ holder server.LocalHomeHolder }

func (*holderRecordingGate) AdmitHome(string) (func(), error) { return func() {}, nil }

func (g *holderRecordingGate) SetLocalHomeHolder(h server.LocalHomeHolder) { g.holder = h }

// TestAttachLocalTenantHomes_GivesTheGateAHolderThatLendsEngines: the gate
// is given a holder that also serves the engines of the attached homes,
// which is how the service registry reaches a tenant's locks and sequences.
func TestAttachLocalTenantHomes_GivesTheGateAHolderThatLendsEngines(t *testing.T) {
	ctx := context.Background()
	reg := newHomeRegistry(t)
	if err := registerHomeTenant(t, reg, "vault").Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	gate := &holderRecordingGate{}
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory}
	if !AttachLocalTenantHomes(n, reg, gate) {
		t.Fatal("AttachLocalTenantHomes = false, want true")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	opener, ok := gate.holder.(homestorage.Opener)
	if !ok {
		t.Fatalf("holder = %T; want a homestorage.Opener", gate.holder)
	}
	svcs, release, err := opener.OpenHomeServices(ctx, "vault")
	if err != nil {
		t.Fatalf("OpenHomeServices: %v", err)
	}
	defer release()
	if err := svcs.KV.Put(ctx, "seq/1", []byte("7")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	store, err := n.TenantHomes().HomeStore(ctx, "vault")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	if v, err := store.Get(ctx, "seq/1"); err != nil || string(v) != "7" {
		t.Fatalf("home store Get = %q, %v; want the record the lent engine wrote", v, err)
	}
}
