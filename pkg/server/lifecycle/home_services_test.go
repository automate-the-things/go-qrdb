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
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// homeServicesSource is the contract the server asserts the published source
// against.
type homeServicesSource interface {
	OpenHomeServices(ctx context.Context, tenantID string) (*server.DatabaseServices, func(), error)
	PeekHomeServices(ctx context.Context, tenantID string) (*server.DatabaseServices, func(), error)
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

// TestHomeServices_StoreCannotOpen: a home whose store cannot be opened
// refuses the operation with the tenant's typed error, gives the admission
// back and leaves no home open; the next operation opens it once the store
// can be opened.
func TestHomeServices_StoreCannotOpen(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	gate := &closableGate{}
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{Backend: database.BackendPebble, DataDir: f.dataDir, Registry: f.reg})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes: %v", err)
	}
	t.Cleanup(func() { _ = homes.Close() })
	src := &homeServiceSource{homes: homes, registry: f.reg, gate: gate}
	f.addTenant(t, "acme")
	// A file stands where the home's directory goes.
	dir := homes.HomeDir("acme")
	if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(dir, nil, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var homeErr *LocalTenantHomeError
	_, release, err := src.OpenHomeServices(ctx, "acme")
	if err == nil {
		release()
	}
	if !errors.As(err, &homeErr) || homeErr.TenantID != "acme" {
		t.Fatalf("OpenHomeServices = %v, want a LocalTenantHomeError of acme", err)
	}
	if gate.held != 0 {
		t.Errorf("the gate holds %d operations after the refusal", gate.held)
	}
	if open := src.OpenHomes(); len(open) != 0 {
		t.Errorf("OpenHomes = %v after the refusal, want none", open)
	}

	if err := os.Remove(dir); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	_, release, err = src.OpenHomeServices(ctx, "acme")
	if err != nil {
		t.Fatalf("OpenHomeServices once the directory can be made: %v", err)
	}
	release()
}

// TestHomeServices_PeekLeavesTheHomeIdle: a peek reads an open home and holds
// it while it runs, but the pool still closes the home as idle afterwards. A
// peek never opens a home, and is refused by a closed gate, for an unknown
// tenant, over another barrier and while the home closes.
func TestHomeServices_PeekLeavesTheHomeIdle(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	f.homes.pool.idle = time.Hour
	gate := &closableGate{}
	src := &homeServiceSource{homes: f.homes, registry: f.reg, gate: gate}
	tb := f.addTenant(t, "acme")
	f.putHome(t, "acme", "k", "v")
	h := openHome(t, f.homes, tb)
	old := time.Now().Add(-2 * time.Hour)
	h.gateMu.Lock()
	h.lastUsed = old
	h.gateMu.Unlock()

	svcs, release, err := src.PeekHomeServices(ctx, "acme")
	if err != nil {
		t.Fatalf("PeekHomeServices: %v", err)
	}
	if svcs != h.bundle {
		t.Error("the peek returned other engines than the open home's")
	}
	f.homes.sweepIdle()
	if !f.homeIsOpen("acme") {
		t.Fatal("the pool closed a home a peek holds")
	}
	release()
	if gate.held != 0 {
		t.Errorf("the gate holds %d operations after the peek", gate.held)
	}

	gate.closed = true
	if _, _, err := src.PeekHomeServices(ctx, "acme"); !errors.Is(err, errGateClosed) {
		t.Errorf("peek past a closed gate = %v, want errGateClosed", err)
	}
	gate.closed = false
	if _, _, err := src.PeekHomeServices(ctx, "nobody"); err == nil {
		t.Error("an unknown tenant's home was peeked at")
	}
	if _, _, err := f.homes.peekHome(seal.WrapTenantBarrier("acme", tb.Barrier())); !errors.Is(err, homecoord.ErrHomeUnavailable) {
		t.Errorf("peek over another barrier = %v, want ErrHomeUnavailable", err)
	}
	setClosing := func(closing bool) {
		h.gateMu.Lock()
		defer h.gateMu.Unlock()
		h.closing = closing
	}
	setClosing(true)
	if _, _, err := src.PeekHomeServices(ctx, "acme"); !errors.Is(err, ErrLocalHomeClosing) {
		t.Errorf("peek at a closing home = %v, want ErrLocalHomeClosing", err)
	}
	setClosing(false)

	f.homes.sweepIdle()
	if f.homeIsOpen("acme") {
		t.Fatal("the peek counted as a use: the idle home stayed open")
	}
	if _, _, err := src.PeekHomeServices(ctx, "acme"); !errors.Is(err, homecoord.ErrHomeUnavailable) {
		t.Errorf("peek at a closed home = %v, want ErrHomeUnavailable", err)
	}
	if f.homeIsOpen("acme") {
		t.Error("a peek opened the home")
	}
	if gate.held != 0 {
		t.Errorf("refused peeks left the gate holding %d operations", gate.held)
	}
}

// migrationCtx marks the context contextGate admits past its fence.
type migrationCtx struct{}

// contextGate is a closableGate that admits a marked context while closed.
type contextGate struct{ closableGate }

// AdmitHomeContext implements tenant.ContextHomeAdmission.
func (g *contextGate) AdmitHomeContext(ctx context.Context, tenantID string) (func(), error) {
	if ctx.Value(migrationCtx{}) != nil {
		g.held++
		return func() { g.held-- }, nil
	}
	return g.AdmitHome(tenantID)
}

// TestHomeServices_GateReadsTheContext: a gate that admits by context is asked
// with the operation's own, so the migration that closed it still opens the
// home while every other operation is refused.
func TestHomeServices_GateReadsTheContext(t *testing.T) {
	f := encryptedHomeFixture(t)
	gate := &contextGate{closableGate{closed: true}}
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory}
	if !AttachLocalTenantHomes(n, f.reg, gate) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	f.addTenant(t, "acme")
	src, ok := homecoord.HomeServices(f.reg).(homeServicesSource)
	if !ok {
		t.Fatalf("published source is %T", homecoord.HomeServices(f.reg))
	}

	if _, _, err := src.OpenHomeServices(context.Background(), "acme"); !errors.Is(err, errGateClosed) {
		t.Errorf("open past the closed gate = %v, want errGateClosed", err)
	}
	svcs, release, err := src.OpenHomeServices(context.WithValue(context.Background(), migrationCtx{}, true), "acme")
	if err != nil || svcs.KV == nil {
		t.Fatalf("open under the migration's context = %+v, %v", svcs, err)
	}
	release()
	if gate.held != 0 {
		t.Errorf("the gate holds %d operations after their release", gate.held)
	}
}
