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

package rest

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	rewrapKeyPath = "/v1/credentials/rewrap-key"
	keyStatusPath = "/v1/credentials/key-status"
)

// serveKeys sends one request to srv as an HTTPS client does.
func serveKeys(srv *Server, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.TLS = &tls.ConnectionState{}
	rec := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(rec, req)
	return rec
}

// custodianKeysServer returns a server over svc whose every caller holds the
// data-key permissions in the system tenant.
func custodianKeysServer(t *testing.T, svc service.CredentialServicer) *Server {
	t.Helper()
	roles, callers := authtest.CredentialKeyCallers(t)
	return keysServer(svc, roles, callers[0])
}

func keysServer(svc service.CredentialServicer, roles role.RoleServicer, c authtest.ClusterAdminCaller) *Server {
	caller := authtest.NewFixedAuthenticator(c.Identity)
	return NewServer(nil, &mockAdminService{}, "127.0.0.1:0", WithCredentialService(svc),
		WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
			authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))))
}

// TestCredentialKeys_Authorization: over REST only the system tenant's holder
// of the permissions reaches the data-key verbs.
func TestCredentialKeys_Authorization(t *testing.T) {
	roles, callers := authtest.CredentialKeyCallers(t)
	for _, c := range callers {
		t.Run(c.Name, func(t *testing.T) {
			keys := &authtest.CredentialKeys{}
			srv := keysServer(keys, roles, c)
			rewrap := serveKeys(srv, http.MethodPost, rewrapKeyPath, "{}")
			st := serveKeys(srv, http.MethodGet, keyStatusPath, "")
			if !c.Admitted {
				if rewrap.Code != http.StatusForbidden || st.Code != http.StatusForbidden || keys.Calls() != 0 {
					t.Fatalf("rewrap = %d, key status = %d, calls = %d; want both refused", rewrap.Code, st.Code, keys.Calls())
				}
				return
			}
			if rewrap.Code != http.StatusNoContent || st.Code != http.StatusOK || keys.Calls() != 2 {
				t.Fatalf("rewrap = %d %s, key status = %d %s, calls = %d; want both served",
					rewrap.Code, rewrap.Body, st.Code, st.Body, keys.Calls())
			}
			var got transport.CredentialKeyStatusResponse
			if err := json.Unmarshal(st.Body.Bytes(), &got); err != nil {
				t.Fatalf("decode %s: %v", st.Body, err)
			}
			var want transport.CredentialKeyStatusResponse
			for _, w := range authtest.CredentialKeyWrappings() {
				want.Wrappings = append(want.Wrappings, transport.CredentialKeyWrapping(w))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("key status = %+v, want %+v", got, want)
			}
		})
	}
}

// TestRewrapCredentialKey_TakesNoKeyFromTheCaller: a body that names a key or
// a wrapper is refused and nothing is rewrapped.
func TestRewrapCredentialKey_TakesNoKeyFromTheCaller(t *testing.T) {
	keys := &authtest.CredentialKeys{}
	srv := custodianKeysServer(t, keys)
	for _, body := range []string{`{"key":"AAAA"}`, `{"wrapper":"kms"}`} {
		if rec := serveKeys(srv, http.MethodPost, rewrapKeyPath, body); rec.Code != http.StatusBadRequest {
			t.Fatalf("body %s: status = %d, want 400", body, rec.Code)
		}
	}
	if n := keys.Calls(); n != 0 {
		t.Fatalf("%d refused calls reached the service", n)
	}
	if rec := serveKeys(srv, http.MethodPost, rewrapKeyPath, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("empty body: status = %d, want 204", rec.Code)
	}
}

func TestCredentialKeys_Errors(t *testing.T) {
	for name, tt := range map[string]struct {
		svc service.CredentialServicer
		err error
	}{
		"verbs not served":   {struct{ service.CredentialServicer }{}, credentials.ErrStrategyNotSupported},
		"no usable wrapping": {&authtest.CredentialKeys{Err: credentials.ErrDataKeyUnavailable}, credentials.ErrDataKeyUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			srv, want := custodianKeysServer(t, tt.svc), mapHTTPError(tt.err)
			if rec := serveKeys(srv, http.MethodPost, rewrapKeyPath, ""); rec.Code != want {
				t.Fatalf("rewrap = %d %s, want %d", rec.Code, rec.Body, want)
			}
			if rec := serveKeys(srv, http.MethodGet, keyStatusPath, ""); rec.Code != want {
				t.Fatalf("key status = %d %s, want %d", rec.Code, rec.Body, want)
			}
		})
	}
}
