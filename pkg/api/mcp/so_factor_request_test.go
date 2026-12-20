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

package mcp

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// TestRequestSOFactor_DestroyedWhenTheRequestEnds: the SO PIN an /mcp
// request presents is destroyed when the HTTP request ends, so a message
// mcp-go answers before any hook or tool middleware -- a notification, an
// unparseable message -- leaves no openable PIN behind (#2636).
func TestRequestSOFactor_DestroyedWhenTheRequestEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/mcp", nil)
	req.TLS = &tls.ConnectionState{}
	req.Header.Set(authmw.SOPINHeader, "correct horse battery staple")

	factor := requestSOFactor(req)
	if factor.PIN == nil {
		t.Fatal("the request's SO factor sealed no PIN")
	}
	defer factor.Destroy()
	if !soPINLive(factor) {
		t.Fatal("the SO PIN was destroyed before the request ended")
	}
	cancel()
	deadline := time.Now().Add(5 * time.Second)
	for soPINLive(factor) {
		if time.Now().After(deadline) {
			t.Fatal("the SO PIN is still live after the request ended")
		}
		time.Sleep(time.Millisecond)
	}
}
