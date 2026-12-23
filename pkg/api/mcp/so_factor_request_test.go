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
