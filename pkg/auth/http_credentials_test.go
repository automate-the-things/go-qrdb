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

package auth

import (
	"context"
	"testing"
)

// TestHTTPAuthorization_RoundTrip verifies the Authorization carrier stores
// and retrieves the raw header value unchanged.
func TestHTTPAuthorization_RoundTrip(t *testing.T) {
	ctx := WithHTTPAuthorization(context.Background(), "Bearer abc.def.ghi")
	if got := HTTPAuthorizationFromContext(ctx); got != "Bearer abc.def.ghi" {
		t.Fatalf("HTTPAuthorizationFromContext = %q, want %q", got, "Bearer abc.def.ghi")
	}
}

// TestHTTPAuthorization_EmptyNotStored verifies an empty header value is not
// stored (WithHTTPAuthorization returns the context unchanged) and an
// unpopulated context reads back empty.
func TestHTTPAuthorization_EmptyNotStored(t *testing.T) {
	base := context.Background()
	ctx := WithHTTPAuthorization(base, "")
	if ctx != base {
		t.Fatal("empty Authorization must not allocate a new context")
	}
	if got := HTTPAuthorizationFromContext(ctx); got != "" {
		t.Fatalf("HTTPAuthorizationFromContext on empty context = %q, want empty", got)
	}
}
