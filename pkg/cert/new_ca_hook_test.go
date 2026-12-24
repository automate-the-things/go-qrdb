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

package cert

import (
	"context"
	"sync/atomic"
	"testing"
)

// TestWithNewCAHook_FiresOncePerLoginCA proves the hook fires when the
// provider first comes to hold a tenant's login CA -- the system tenant's at
// Initialize, a new tenant's at its first issuance -- and not again for a CA
// it already holds. That is what lets a client trust pool rebuild exactly
// when the set of trusted CAs grows.
func TestWithNewCAHook_FiresOncePerLoginCA(t *testing.T) {
	var fired atomic.Int32
	p, _, _ := initializeProvider(t, WithNewCAHook(func() { fired.Add(1) }))
	if got := fired.Load(); got != 1 {
		t.Fatalf("after Initialize the hook fired %d times, want 1 (the system tenant's CA)", got)
	}

	ctx := context.Background()
	if _, err := generateForTest(ctx, p, &testRequest{Username: "alice", TenantID: "acme"}); err != nil {
		t.Fatalf("first issuance for acme: %v", err)
	}
	if got := fired.Load(); got != 2 {
		t.Fatalf("after acme's first issuance the hook fired %d times, want 2", got)
	}

	if _, err := generateForTest(ctx, p, &testRequest{Username: "bob", TenantID: "acme"}); err != nil {
		t.Fatalf("second issuance for acme: %v", err)
	}
	if got := fired.Load(); got != 2 {
		t.Fatalf("a second issuance under a CA already held fired the hook (%d, want 2)", got)
	}

	if _, err := generateForTest(ctx, p, &testRequest{Username: "gina", TenantID: "globex"}); err != nil {
		t.Fatalf("first issuance for globex: %v", err)
	}
	if got := fired.Load(); got != 3 {
		t.Fatalf("after globex's first issuance the hook fired %d times, want 3", got)
	}
}

// TestWithNewCAHook_UnsetIsANoOp proves a provider built without the hook
// issues normally.
func TestWithNewCAHook_UnsetIsANoOp(t *testing.T) {
	p, _, _ := initializeProvider(t)
	if _, err := generateForTest(context.Background(), p, &testRequest{Username: "alice", TenantID: "acme"}); err != nil {
		t.Fatalf("issuance without a hook: %v", err)
	}
}
