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

package requestpath

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSent_KeepsTheOutermostPath(t *testing.T) {
	if path, ok := Sent(context.Background()); ok || path != "" {
		t.Fatalf("Sent on a bare context = %q, %v, want nothing recorded", path, ok)
	}

	outer := httptest.NewRequest(http.MethodPost, "/grpc-web/a%2Fb?q=1", nil)
	ctx := WithSent(outer)
	if path, ok := Sent(ctx); !ok || path != "/grpc-web/a%2Fb" {
		t.Fatalf("Sent = %q, %v, want the escaped path without the query", path, ok)
	}

	inner := httptest.NewRequest(http.MethodPost, "/a/b", nil).WithContext(ctx)
	if path, _ := Sent(WithSent(inner)); path != "/grpc-web/a%2Fb" {
		t.Fatalf("Sent after an inner handler = %q, want the outermost path", path)
	}
}
