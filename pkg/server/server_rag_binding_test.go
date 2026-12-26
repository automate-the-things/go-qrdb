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

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// bindingRAGService records the registry the server binds, applying the bind
// options to a real binding so a test can observe what they do.
type bindingRAGService struct {
	service.RAGServicer
	bound    service.Registry
	bindings int
	binding  *service.RAGBinding
}

func (b *bindingRAGService) BindRegistry(reg service.Registry, opts ...service.RAGBindOption) {
	b.bound = reg
	b.bindings++
	b.binding = service.NewRAGBinding()
	b.binding.Bind(reg, opts...)
}

// Start binds the RAG pipeline to the registry the transports resolve
// through, so RAG records are subject to the same seal, ownership and
// isolation; a node with no database registry leaves it unbound.
func TestStart_BindsRAGToTheTransportRegistry(t *testing.T) {
	with := &bindingRAGService{}
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithRAG(with), WithDatabaseServiceRegistry(newFilledRegistry()))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srv.Stop()
	if with.bindings != 1 || with.bound == nil {
		t.Fatalf("bound %d times to %v, want once to the transport registry", with.bindings, with.bound)
	}
	if _, err := with.bound.KVService("system", "default"); err != nil {
		t.Fatalf("the bound registry does not resolve the default database: %v", err)
	}

	without := &bindingRAGService{}
	srv = New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithRAG(without))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srv.Stop()
	if without.bindings != 1 || without.bound != nil {
		t.Fatalf("a node without a database registry bound %v, want an unbound RAG pipeline", without.bound)
	}
}

// Only a node without request authentication lets a RAG call that carries no
// tenant act for the system tenant; with authentication such a call is
// refused, because every transport binds the caller's tenant.
func TestStart_RAGTenantForUnauthenticatedCalls(t *testing.T) {
	open := &bindingRAGService{}
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithRAG(open), WithDatabaseServiceRegistry(newFilledRegistry()))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srv.Stop()
	if _, err := open.binding.KV(tenant.WithDatabase(context.Background(), "default")); err != nil {
		t.Fatalf("unauthenticated node, call with no tenant: %v", err)
	}

	authed := &bindingRAGService{}
	srv = New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithRAG(authed), WithDatabaseServiceRegistry(newFilledRegistry()),
		WithAuthMiddleware(authmw.New(withoutPermissions{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srv.Stop()
	var required *service.RAGTenantRequiredError
	if _, err := authed.binding.KV(tenant.WithDatabase(context.Background(), "default")); !errors.As(err, &required) {
		t.Fatalf("authenticated node, call with no tenant = %v, want *service.RAGTenantRequiredError", err)
	}
}
