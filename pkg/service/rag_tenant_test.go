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

package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// recordingKVRegistry records the (tenant, database) every KV resolution asks
// for and resolves each to its own store.
type recordingKVRegistry struct {
	Registry
	asked []string
}

func (r *recordingKVRegistry) KVService(tenantID, db string) (KVServicer, error) {
	r.asked = append(r.asked, tenantID+"/"+db)
	return newRAGMockKV(), nil
}

// On an authenticated composition every transport binds the caller's tenant,
// so a RAG call whose context carries none is refused. It used to resolve for
// the system tenant (tenant.FromContext's fallback), handing a caller whose
// tenant was lost the system tenant's records.
func TestRAGBinding_RefusesACallWithNoTenant(t *testing.T) {
	reg := &recordingKVRegistry{}
	b := NewRAGBinding()
	b.Bind(reg)

	_, err := b.KV(context.Background())
	var required *RAGTenantRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("KV with no tenant = %v, want *RAGTenantRequiredError", err)
	}
	if !strings.Contains(err.Error(), "no tenant") {
		t.Errorf("error %q does not say what is missing", err)
	}
	if _, err := b.Vector(context.Background()); !errors.As(err, &required) {
		t.Fatalf("Vector with no tenant = %v, want *RAGTenantRequiredError", err)
	}
	if len(reg.asked) != 0 {
		t.Fatalf("a call with no tenant resolved %v", reg.asked)
	}

	acme := tenant.WithDatabase(tenant.WithTenantID(context.Background(), "acme"), "app")
	if _, err := b.KV(acme); err != nil {
		t.Fatalf("KV for acme: %v", err)
	}
	if reg.asked[0] != "acme/app" {
		t.Fatalf("resolved %v, want acme/app", reg.asked)
	}
}

// A composition with no request authentication names the tenant calls act
// for; a call that does carry a tenant still acts for its own.
func TestRAGBinding_UnauthenticatedTenant(t *testing.T) {
	reg := &recordingKVRegistry{}
	b := NewRAGBinding()
	b.Bind(reg, RAGUnauthenticatedTenant(tenantid.System))

	if _, err := b.KV(context.Background()); err != nil {
		t.Fatalf("KV with no tenant on an unauthenticated composition: %v", err)
	}
	if _, err := b.KV(tenant.WithTenantID(context.Background(), "acme")); err != nil {
		t.Fatalf("KV for acme: %v", err)
	}
	want := []string{tenantid.System + "/" + tenantid.System, "acme/" + tenantid.System}
	if len(reg.asked) != 2 || reg.asked[0] != want[0] || reg.asked[1] != want[1] {
		t.Fatalf("resolved %v, want %v", reg.asked, want)
	}
}
