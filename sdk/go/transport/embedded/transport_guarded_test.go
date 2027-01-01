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

package embedded

import (
	"context"
	"testing"
)

// The guarded verbs' semantics are asserted on every transport by
// conformance.TestGuardedVerbConformanceMatrix; this test keeps the
// embedded transport's closed-transport refusal.
func TestEmbedded_GuardedVerbs_ClosedTransport(t *testing.T) {
	tr, err := New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ctx := context.Background()

	if _, err := tr.PutIfAbsent(ctx, "k", []byte("v")); err == nil {
		t.Error("PutIfAbsent on a closed transport should error")
	}
	if _, err := tr.CompareAndDelete(ctx, "k", []byte("v")); err == nil {
		t.Error("CompareAndDelete on a closed transport should error")
	}
}
