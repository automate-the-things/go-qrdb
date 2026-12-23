// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// homeServicesSource is the contract the server asserts the published source
// against.
type homeServicesSource interface {
	OpenHomeServices(ctx context.Context, tenantID string) (*server.DatabaseServices, func(), error)
	OpenHomes() []string
}

// errGateClosed is what closableGate refuses an admission with.
var errGateClosed = errors.New("gate closed")

// closableGate is a home admission that counts what it admitted.
type closableGate struct {
	closed bool
	held   int
}

// AdmitHome implements tenant.HomeAdmission.
func (g *closableGate) AdmitHome(string) (func(), error) {
	if g.closed {
		return nil, errGateClosed
	}
	g.held++
	return func() { g.held-- }, nil
}

// TestAttachLocalTenantHomes_PublishesHomeServices: attaching the homes makes
// each tenant's engines reachable through the barrier registry: the same
// engines the home store uses, one pointer per open home, admitted by the
// gate, and refused while the tenant is sealed or unknown.
func TestAttachLocalTenantHomes_PublishesHomeServices(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	if homecoord.HomeServices(f.reg) != nil {
		t.Fatal("a source is set before the homes are attached")
	}
	gate := &closableGate{}
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory}
	if !AttachLocalTenantHomes(n, f.reg, gate) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	src, ok := homecoord.HomeServices(f.reg).(homeServicesSource)
	if !ok {
		t.Fatalf("published source is %T", homecoord.HomeServices(f.reg))
	}
	tb := f.addTenant(t, "acme")

	first, releaseFirst, err := src.OpenHomeServices(ctx, "acme")
	if err != nil {
		t.Fatalf("OpenHomeServices: %v", err)
	}
	second, releaseSecond, err := src.OpenHomeServices(ctx, "acme")
	if err != nil {
		t.Fatalf("OpenHomeServices again: %v", err)
	}
	if first != second {
		t.Error("one open home returned two service sets")
	}
	if err := first.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	h, err := n.localHomes.openUnleased(tb)
	if err != nil {
		t.Fatalf("openUnleased: %v", err)
	}
	if got, err := h.Services().KV.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Errorf("the home store reads %q, %v; want the record written through the source", got, err)
	}
	if !slices.Contains(src.OpenHomes(), "acme") {
		t.Errorf("OpenHomes = %v, want acme", src.OpenHomes())
	}
	if gate.held != 2 {
		t.Errorf("the gate holds %d operations, want 2", gate.held)
	}
	releaseFirst()
	releaseSecond()
	if gate.held != 0 {
		t.Errorf("the gate holds %d operations after their release", gate.held)
	}

	gate.closed = true
	if _, _, err := src.OpenHomeServices(ctx, "acme"); !errors.Is(err, errGateClosed) {
		t.Errorf("open past a closed gate = %v, want errGateClosed", err)
	}
	gate.closed = false
	if _, _, err := src.OpenHomeServices(ctx, "nobody"); err == nil {
		t.Error("an unknown tenant's home opened")
	}
	if err := tb.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, _, err := src.OpenHomeServices(ctx, "acme"); err == nil {
		t.Error("a sealed tenant's home opened")
	}
	if gate.held != 0 {
		t.Errorf("refused opens left the gate holding %d operations", gate.held)
	}
}
