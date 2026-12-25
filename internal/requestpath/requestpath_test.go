// Copyright (c) 2026 Jeremy Hahn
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
