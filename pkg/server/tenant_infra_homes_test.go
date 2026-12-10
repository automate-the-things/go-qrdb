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

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// standaloneHomesInfra builds the tenant infrastructure of a standalone
// memory node over a real barrier registry holding ids.
func standaloneHomesInfra(t *testing.T, ids ...string) (*seal.BarrierRegistry, *TenantInfra) {
	t.Helper()
	reg := homeTestRegistry(t, ids...)
	ti, err := BuildTenantInfra(TenantInfraConfig{
		Ctx:         context.Background(),
		BarrierReg:  reg,
		Logger:      reattachTestLogger(),
		NodeBackend: database.BackendMemory,
	})
	if err != nil {
		t.Fatalf("BuildTenantInfra: %v", err)
	}
	t.Cleanup(func() { _ = ti.CloseHomes() })
	return reg, ti
}

func putHome(t *testing.T, ti *TenantInfra, id string) {
	t.Helper()
	if err := mustServices(t, ti.Homes, id).KV.Put(tenantCtx(id), "k", []byte(id)); err != nil {
		t.Fatalf("%s Put: %v", id, err)
	}
}

// TestBuildTenantInfra_StandaloneBuildsHomesAndVectors: a standalone node
// with a barrier registry gets one home engine per tenant, each serving its
// tenant's vector service from the per-tenant vector stores.
func TestBuildTenantInfra_StandaloneBuildsHomesAndVectors(t *testing.T) {
	_, ti := standaloneHomesInfra(t, "acme")
	if ti.Homes == nil || ti.Vectors == nil {
		t.Fatalf("Homes %v, Vectors %v: want both on a standalone node", ti.Homes, ti.Vectors)
	}
	ctx := tenantCtx("acme")
	s := mustServices(t, ti.Homes, "acme")
	if err := s.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := s.KV.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("Get = %q, %v", got, err)
	}
	if _, err := s.Vector.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if !ti.Homes.Started("acme") || !ti.Vectors.Open("acme") {
		t.Fatal("home or vector store not open after use")
	}
}

// TestBuildTenantInfra_TenantHomesConfigRefused: a negative max_open or a
// malformed idle_close is refused with a typed configuration error and no
// registry is built.
func TestBuildTenantInfra_TenantHomesConfigRefused(t *testing.T) {
	reg := homeTestRegistry(t)
	for _, tc := range []struct {
		name  string
		homes qrdbconfig.TenantHomesConfig
		field string
	}{
		{"negative max_open", qrdbconfig.TenantHomesConfig{MaxOpen: -1}, "TenantHomes.MaxOpen"},
		{"malformed idle_close", qrdbconfig.TenantHomesConfig{IdleClose: "soon"}, "TenantHomes.IdleClose"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ti, err := BuildTenantInfra(TenantInfraConfig{Ctx: context.Background(), BarrierReg: reg, Logger: reattachTestLogger(), TenantHomes: tc.homes})
			var cfgErr *TenantInfraConfigError
			if !errors.As(err, &cfgErr) || cfgErr.Field != tc.field {
				t.Fatalf("BuildTenantInfra = %v, %v; want *TenantInfraConfigError on %s", ti, err, tc.field)
			}
		})
	}
}

// TestBuildTenantInfra_UnsupportedNodeBackendRefused: a node backend no home
// can run on is refused, and the vector stores built beside it are closed.
func TestBuildTenantInfra_UnsupportedNodeBackendRefused(t *testing.T) {
	reg := homeTestRegistry(t)
	ti, err := BuildTenantInfra(TenantInfraConfig{Ctx: context.Background(), BarrierReg: reg, Logger: reattachTestLogger(), NodeBackend: "tape"})
	var cfgErr *TenantInfraConfigError
	if !errors.As(err, &cfgErr) || cfgErr.Field != "NodeBackend" {
		t.Fatalf("BuildTenantInfra = %v, %v; want *TenantInfraConfigError on NodeBackend", ti, err)
	}
}

// TestTenantInfra_TenantSealClosesHomeAndUnsealReopens: the cluster seal
// enforcer closes a sealed tenant's home and vector store without fencing
// it, so the home reopens once the barrier is unsealed; another tenant's
// home stays open.
func TestTenantInfra_TenantSealClosesHomeAndUnsealReopens(t *testing.T) {
	reg, ti := standaloneHomesInfra(t, "acme", "globex")
	putHome(t, ti, "acme")
	putHome(t, ti, "globex")

	enforcer := &SealEnforcer{Barriers: reg, Homes: ti}
	if err := enforcer.SealTenant(context.Background(), "acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if ti.Homes.Started("acme") || ti.Vectors.Open("acme") {
		t.Fatal("sealed tenant's home or vector store still open")
	}
	if !ti.Homes.Started("globex") {
		t.Fatal("the other tenant's home closed on acme's seal")
	}
	if _, err := ti.Homes.Services(tenantCtx("acme"), "acme"); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("Services while sealed: %v, want seal.ErrSealed", err)
	}

	tb, err := reg.GetTenant("acme")
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.Barrier().Unseal(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	putHome(t, ti, "acme")
}

// TestTenantInfra_SealedBarrierClosesOpenHomeOnNextRequest: a tenant sealed
// by its own barrier call, with no seal path closing its home, has the home
// closed by the first request that finds the barrier sealed.
func TestTenantInfra_SealedBarrierClosesOpenHomeOnNextRequest(t *testing.T) {
	reg, ti := standaloneHomesInfra(t, "acme")
	putHome(t, ti, "acme")
	if err := reg.SealTenant("acme"); err != nil {
		t.Fatal(err)
	}
	if !ti.Homes.Started("acme") {
		t.Fatal("home closed before any request found the seal")
	}
	if _, err := ti.Homes.Services(tenantCtx("acme"), "acme"); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("Services while sealed: %v, want seal.ErrSealed", err)
	}
	if ti.Homes.Started("acme") || ti.Homes.OpenCount() != 0 {
		t.Fatal("home still open after a request found its barrier sealed")
	}
}

// TestTenantInfra_NodeSealClosesEveryOpenHome: sealing the node (every
// tenant barrier, then the system barrier) closes every open home and
// vector store through the system barrier's sealing observer.
func TestTenantInfra_NodeSealClosesEveryOpenHome(t *testing.T) {
	reg, ti := standaloneHomesInfra(t, "acme", "globex")
	for _, id := range []string{"acme", "globex"} {
		putHome(t, ti, id)
		if _, err := ti.Vectors.Service(id).CreateNamespace(tenantCtx(id), &service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
			t.Fatalf("%s CreateNamespace: %v", id, err)
		}
	}
	if err := reg.SealAll(); err != nil {
		t.Fatalf("SealAll: %v", err)
	}
	if n, v := ti.Homes.OpenCount(), ti.Vectors.OpenCount(); n != 0 || v != 0 {
		t.Fatalf("after the node seal: %d homes and %d vector stores open, want none", n, v)
	}
}

// TestTenantInfra_DeleteFencesHome: the tenant runtime closer a delete runs
// before removing the data root closes the home and fences it, so no request
// reopens it while the tenant is torn down.
func TestTenantInfra_DeleteFencesHome(t *testing.T) {
	_, ti := standaloneHomesInfra(t, "acme")
	putHome(t, ti, "acme")

	c := &tenantRuntimeCloser{}
	WithTenantHomeCloser(ti)(c)
	if err := c.CloseTenantRuntime(context.Background(), "acme"); err != nil {
		t.Fatalf("CloseTenantRuntime: %v", err)
	}
	if ti.Homes.Started("acme") || ti.Vectors.Open("acme") {
		t.Fatal("home or vector store open after the runtime close")
	}
	if _, err := ti.Homes.Services(tenantCtx("acme"), "acme"); !errors.Is(err, ErrTenantFenced) {
		t.Fatalf("Services after the runtime close: %v, want ErrTenantFenced", err)
	}
}

// TestWithTenantHomeCloser_NoHomesClosesNone: infrastructure without homes or
// vector stores adds no home closer, and the nil-receiver close methods are
// no-ops.
func TestWithTenantHomeCloser_NoHomesClosesNone(t *testing.T) {
	c := &tenantRuntimeCloser{}
	WithTenantHomeCloser(&TenantInfra{})(c)
	WithTenantHomeCloser(nil)(c)
	if c.homes != nil {
		t.Fatal("home closer wired without homes")
	}
	var ti *TenantInfra
	if err := errors.Join(ti.CloseTenantHome("acme"), ti.FenceTenantHome("acme"), ti.CloseOpenHomes(), ti.CloseHomes()); err != nil {
		t.Fatalf("nil TenantInfra close: %v", err)
	}
	empty := &TenantInfra{}
	if err := errors.Join(empty.CloseTenantHome("acme"), empty.CloseOpenHomes(), empty.CloseHomes()); err != nil {
		t.Fatalf("empty TenantInfra close: %v", err)
	}
}

// TestTenantInfra_VectorsOnlyCloses: with vector stores and no home engines
// (a raft node), the tenant and node close paths close the vector stores.
func TestTenantInfra_VectorsOnlyCloses(t *testing.T) {
	reg := homeTestRegistry(t, "acme")
	ti := &TenantInfra{Vectors: NewTenantVectors(TenantVectorsConfig{Barriers: reg, Memory: true, Logger: reattachTestLogger()})}
	t.Cleanup(func() { _ = ti.CloseHomes() })
	n := 0
	open := func() {
		t.Helper()
		n++
		ns := fmt.Sprintf("emb%d", n)
		if _, err := ti.Vectors.Service("acme").CreateNamespace(tenantCtx("acme"), &service.CreateNamespaceRequest{Namespace: ns, Dimension: 2, DistanceMetric: "cosine"}); err != nil {
			t.Fatalf("CreateNamespace(%s): %v", ns, err)
		}
		if !ti.Vectors.Open("acme") {
			t.Fatal("vector store not open after use")
		}
	}
	for name, closeFn := range map[string]func() error{
		"tenant seal": func() error { return ti.CloseTenantHome("acme") },
		"delete":      func() error { return ti.FenceTenantHome("acme") },
		"node seal":   ti.CloseOpenHomes,
	} {
		open()
		if err := closeFn(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if ti.Vectors.Open("acme") {
			t.Fatalf("%s left the vector store open", name)
		}
	}
	if err := ti.CloseHomes(); err != nil {
		t.Fatalf("CloseHomes: %v", err)
	}
}
