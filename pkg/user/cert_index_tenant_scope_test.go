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

package user

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Scenario (e): the cert-SPKI index is tenant-scoped. Two users in different
// tenants binding the SAME SPKI thumbprint must NOT collide — each resolves to
// its own identity under its own tenant, and a lookup in tenant A never
// resolves the user in tenant B. Each tenant has its own store, as the routed
// factor service keeps its factors: within one store a key is one account's
// factor.
func TestCertThumbprintIndex_TenantScoped_NoCollision(t *testing.T) {
	svc, err := NewRoutingService(&fakeResolver{
		shared: newFakeKVStore(),
		tenants: map[string]kvstore.KVStore{
			"tenant-a": newFakeKVStore(),
			"tenant-b": newFakeKVStore(),
		},
	}, newTestIDGen(t))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}

	ctxA := tenant.WithTenantID(t.Context(), "tenant-a")
	ctxB := tenant.WithTenantID(t.Context(), "tenant-b")

	userA, err := svc.CreateUser(ctxA, &CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice", TenantID: "tenant-a"})
	if err != nil {
		t.Fatalf("create userA: %v", err)
	}
	userB, err := svc.CreateUser(ctxB, &CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice", TenantID: "tenant-b"})
	if err != nil {
		t.Fatalf("create userB: %v", err)
	}

	// Same physical certificate / thumbprint bound in both tenants.
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	cert := makeCertForKey(t, key, "alice", 1)
	tp := ComputeSPKIThumbprint(cert)

	if _, err := svc.AddCertBinding(ctxA, userA.ID, tp, 0); err != nil {
		t.Fatalf("bind A: %v", err)
	}
	if _, err := svc.AddCertBinding(ctxB, userB.ID, tp, 0); err != nil {
		t.Fatalf("bind B: %v", err)
	}

	// Lookup in tenant A resolves userA.
	gotA, err := svc.UserByCertThumbprint(ctxA, tp)
	if err != nil {
		t.Fatalf("lookup A: %v", err)
	}
	if gotA.ID != userA.ID {
		t.Fatalf("tenant A lookup resolved %d, want %d", gotA.ID, userA.ID)
	}

	// Lookup in tenant B resolves userB — proving no global collision.
	gotB, err := svc.UserByCertThumbprint(ctxB, tp)
	if err != nil {
		t.Fatalf("lookup B: %v", err)
	}
	if gotB.ID != userB.ID {
		t.Fatalf("tenant B lookup resolved %d, want %d", gotB.ID, userB.ID)
	}

	if gotA.ID == gotB.ID {
		t.Fatal("tenant A and B resolved the same identity — index is not tenant-scoped")
	}
}

// A lookup in a tenant with no binding for the thumbprint must miss, even when
// another tenant has the binding.
func TestCertThumbprintIndex_WrongTenant_Misses(t *testing.T) {
	svc := newTestStore(t)
	ctxA := tenant.WithTenantID(t.Context(), "tenant-a")
	ctxC := tenant.WithTenantID(t.Context(), "tenant-c")

	userA, err := svc.CreateUser(ctxA, &CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice", TenantID: "tenant-a"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	cert := makeCertForKey(t, key, "alice", 1)
	tp := ComputeSPKIThumbprint(cert)
	if _, err := svc.AddCertBinding(ctxA, userA.ID, tp, 0); err != nil {
		t.Fatalf("bind: %v", err)
	}

	if _, err := svc.UserByCertThumbprint(ctxC, tp); err == nil {
		t.Fatal("expected miss in tenant-c (no binding), got resolution")
	}
}
