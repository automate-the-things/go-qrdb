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
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// Test infrastructure: a generic httptest.Server-backed Transport that
// pattern-matches inbound requests.
// ===========================================================================

// route describes one inbound HTTP handler. The matcher is invoked in
// the order added.
type route struct {
	match func(r *http.Request) bool
	fn    http.HandlerFunc
}

// routerServer is a tiny pattern-matching HTTP test server that lets each
// test attach its own routes inline.
type routerServer struct {
	routes []route
}

func (rs *routerServer) handle(matcher func(*http.Request) bool, fn http.HandlerFunc) {
	rs.routes = append(rs.routes, route{match: matcher, fn: fn})
}

func (rs *routerServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	for _, rt := range rs.routes {
		if rt.match(r) {
			rt.fn(w, r)
			return
		}
	}
	http.NotFound(w, r)
}

// newExtTransport returns a Transport wired to an httptest.Server backed
// by the given routerServer.
func newExtTransport(t *testing.T) (*Transport, *routerServer, *httptest.Server) {
	t.Helper()
	rs := &routerServer{}
	srv := httptest.NewServer(rs)
	t.Cleanup(srv.Close)
	return newWiredTransport(srv), rs, srv
}

// pathPrefix returns a matcher for a specific method+path-prefix combination.
func pathPrefix(method, prefix string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		return r.Method == method && strings.HasPrefix(r.URL.Path, prefix)
	}
}

// exactPath returns a matcher for a specific method+path combination.
func exactPath(method, path string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		return r.Method == method && r.URL.Path == path
	}
}

// writeJSON encodes v as JSON into w with a 200 status code.
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// ===========================================================================
// CredentialSubmit / Strategy / Delete  (rest/transport_credentials.go)
// ===========================================================================

func TestRESTCredentialSubmit_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var captured transport.CredentialSubmitRequest
	rs.handle(exactPath(http.MethodPost, "/v1/credentials/submit"), func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&captured)
		w.WriteHeader(http.StatusNoContent)
	})

	if err := rt.CredentialSubmit(context.Background(), &transport.CredentialSubmitRequest{
		Name:  "db",
		Value: []byte("secret"),
	}); err != nil {
		t.Fatalf("CredentialSubmit: %v", err)
	}
	if captured.Name != "db" || string(captured.Value) != "secret" {
		t.Errorf("captured = %+v", captured)
	}
}

func TestRESTCredentialSubmit_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/credentials/submit"), func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	err := rt.CredentialSubmit(context.Background(), &transport.CredentialSubmitRequest{Name: "x"})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected RequestError, got %T", err)
	}
}

func TestRESTCredentialSubmit_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.CredentialSubmit(context.Background(), &transport.CredentialSubmitRequest{})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTCredentialStrategy_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/credentials/strategy"), func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, &transport.CredentialStrategyResponse{Strategy: "vault"})
	})

	resp, err := rt.CredentialStrategy(context.Background())
	if err != nil {
		t.Fatalf("CredentialStrategy: %v", err)
	}
	if resp.Strategy != "vault" {
		t.Errorf("Strategy = %q", resp.Strategy)
	}
}

func TestRESTCredentialStrategy_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/credentials/strategy"), func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusServiceUnavailable)
	})
	_, err := rt.CredentialStrategy(context.Background())
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected RequestError, got %T", err)
	}
}

func TestRESTCredentialStrategy_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.CredentialStrategy(context.Background())
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTCredentialStrategy_BadJSON(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/credentials/strategy"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{{not valid"))
	})
	_, err := rt.CredentialStrategy(context.Background())
	if err == nil {
		t.Fatal("expected JSON decode error")
	}
}

func TestRESTCredentialDelete_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var capturedPath string
	rs.handle(pathPrefix(http.MethodDelete, "/v1/credentials/"), func(w http.ResponseWriter, r *http.Request) {
		capturedPath = r.URL.Path
		w.WriteHeader(http.StatusNoContent)
	})
	if err := rt.CredentialDelete(context.Background(), "expired-token"); err != nil {
		t.Fatalf("CredentialDelete: %v", err)
	}
	if capturedPath != "/v1/credentials/expired-token" {
		t.Errorf("path = %q", capturedPath)
	}
}

func TestRESTCredentialDelete_OK_Status(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodDelete, "/v1/credentials/"), func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if err := rt.CredentialDelete(context.Background(), "x"); err != nil {
		t.Fatalf("CredentialDelete: %v", err)
	}
}

func TestRESTCredentialDelete_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodDelete, "/v1/credentials/"), func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "fail", http.StatusForbidden)
	})
	err := rt.CredentialDelete(context.Background(), "x")
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected RequestError, got %T", err)
	}
}

func TestRESTCredentialDelete_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.CredentialDelete(context.Background(), "x")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

// ===========================================================================
// Scan / Exists / Capabilities  (rest/transport.go)
// ===========================================================================

func TestRESTScan_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/kv/scan"), func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, &transport.KVScanResponse{Pairs: map[string][]byte{
			"p/a": []byte("v1"),
			"p/b": []byte("v2"),
		}})
	})
	out, err := rt.Scan(context.Background(), "p/")
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(out) != 2 {
		t.Errorf("len = %d", len(out))
	}
}

func TestRESTScan_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/kv/scan"), func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "fail", http.StatusInternalServerError)
	})
	_, err := rt.Scan(context.Background(), "p")
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTScan_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.Scan(context.Background(), "p")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTExists_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.Exists(context.Background(), "k")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTCapabilities_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/capabilities"), func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, &transport.CapabilitiesResponse{
			WireVersion: 7,
			KV:          true,
			MVCC:        true,
			Index:       true,
		})
	})
	caps, err := rt.Capabilities(context.Background())
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if !caps.KV || !caps.MVCC {
		t.Errorf("caps = %+v", caps)
	}
	if caps.WireVersion != 7 {
		t.Errorf("WireVersion = %d, want 7", caps.WireVersion)
	}
}

// TestRESTCapabilities_RAG: the "rag" field of /capabilities reaches the
// SDK, both ways.
func TestRESTCapabilities_RAG(t *testing.T) {
	for _, want := range []bool{true, false} {
		rt, rs, _ := newExtTransport(t)
		rs.handle(exactPath(http.MethodGet, "/capabilities"), func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, map[string]any{"kv": true, "vector": want, "rag": want})
		})
		caps, err := rt.Capabilities(context.Background())
		if err != nil {
			t.Fatalf("Capabilities (rag=%v): %v", want, err)
		}
		if caps.RAG != want {
			t.Fatalf("RAG = %v, want %v", caps.RAG, want)
		}
	}
}

func TestRESTCapabilities_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/capabilities"), func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "fail", http.StatusInternalServerError)
	})
	_, err := rt.Capabilities(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTCapabilities_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.Capabilities(context.Background())
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

// ===========================================================================
// DEK transport tests
// ===========================================================================

func TestRESTDEK_EncryptPostsBase64Body(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/dek/encrypt"), func(w http.ResponseWriter, r *http.Request) {
		var req transport.TenantDEKEncryptRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode: %v", err)
		}
		if string(req.Plaintext) != "secret" || string(req.AAD) != "ctx" {
			t.Errorf("request = %+v", req)
		}
		writeJSON(w, &transport.TenantDEKEncryptResponse{Ciphertext: []byte("QDEK..."), Version: 2})
	})
	resp, err := rt.TenantDEKEncrypt(context.Background(), &transport.TenantDEKEncryptRequest{Plaintext: []byte("secret"), AAD: []byte("ctx")})
	if err != nil || resp.Version != 2 || string(resp.Ciphertext) != "QDEK..." {
		t.Fatalf("TenantDEKEncrypt = %+v, %v", resp, err)
	}
}

func TestRESTDEK_StatusCarriesTheTenantQuery(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/dek/status"), func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("tenant_id"); got != "acme" {
			t.Errorf("tenant_id = %q", got)
		}
		writeJSON(w, &transport.TenantDEKStatusResponse{TenantID: "acme", CurrentVersion: 3, Versions: []transport.TenantDEKVersion{{Version: 3}}})
	})
	st, err := rt.TenantDEKStatus(context.Background(), &transport.TenantDEKRequest{TenantID: "acme"})
	if err != nil || st.CurrentVersion != 3 || len(st.Versions) != 1 {
		t.Fatalf("TenantDEKStatus = %+v, %v", st, err)
	}
}

// TestRESTDEK_EveryVerbHitsItsRoute drives the remaining verbs against their
// routes and checks the decoded bodies.
func TestRESTDEK_EveryVerbHitsItsRoute(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	status := &transport.TenantDEKStatusResponse{TenantID: "acme", CurrentVersion: 2}
	rs.handle(exactPath(http.MethodPost, "/v1/dek/rotate"), func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, status) })
	rs.handle(exactPath(http.MethodPost, "/v1/dek/retire"), func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, status) })
	rs.handle(exactPath(http.MethodPost, "/v1/dek/decrypt"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.TenantDEKDecryptResponse{Plaintext: []byte("p"), Version: 1})
	})
	rs.handle(exactPath(http.MethodPost, "/v1/dek/rewrap"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.TenantDEKRewrapResponse{Ciphertext: []byte("c"), FromVersion: 1, ToVersion: 2})
	})
	ctx := context.Background()
	if st, err := rt.TenantDEKRotate(ctx, &transport.TenantDEKRequest{}); err != nil || st.CurrentVersion != 2 {
		t.Errorf("rotate = %+v, %v", st, err)
	}
	if st, err := rt.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: 1}); err != nil || st.CurrentVersion != 2 {
		t.Errorf("retire = %+v, %v", st, err)
	}
	if d, err := rt.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: []byte("c")}); err != nil || string(d.Plaintext) != "p" {
		t.Errorf("decrypt = %+v, %v", d, err)
	}
	if r, err := rt.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{Ciphertext: []byte("c")}); err != nil || r.ToVersion != 2 {
		t.Errorf("rewrap = %+v, %v", r, err)
	}
}

// TestRESTDEK_NamedKeyRoutes: the named-key methods hit their routes and
// every verb that takes a key name sends it, in the query on a GET and in the
// body on a POST.
func TestRESTDEK_NamedKeyRoutes(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	status := &transport.TenantDEKStatusResponse{TenantID: "acme", KeyName: "a&b", CurrentVersion: 2}
	key := transport.TenantDEKKey{TenantID: "acme", Name: "a&b", CurrentVersion: 1}
	hits := map[string]int{}
	get := func(path, wantKey string, answer any) {
		rs.handle(exactPath(http.MethodGet, path), func(w http.ResponseWriter, r *http.Request) {
			hits[path]++
			if q := r.URL.Query(); q.Get("tenant_id") != "acme" || q.Get("key_name") != wantKey {
				t.Errorf("%s query = %v", path, q)
			}
			writeJSON(w, answer)
		})
	}
	post := func(path string, answer any) {
		rs.handle(exactPath(http.MethodPost, path), func(w http.ResponseWriter, r *http.Request) {
			hits[path]++
			var body transport.TenantDEKKeyRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.TenantID != "acme" || body.KeyName != "a&b" {
				t.Errorf("%s body = %+v, %v", path, body, err)
			}
			writeJSON(w, answer)
		})
	}
	get("/v1/dek/status", "a&b", status)
	get("/v1/dek/keys", "", &transport.TenantDEKListKeysResponse{Keys: []transport.TenantDEKKey{key}})
	post("/v1/dek/keys/create", &key)
	post("/v1/dek/keys/disable", status)
	post("/v1/dek/keys/destroy", status)
	post("/v1/dek/rotate", status)
	post("/v1/dek/rewrap-key", status)
	post("/v1/dek/encrypt", &transport.TenantDEKEncryptResponse{Version: 2})
	post("/v1/dek/decrypt", &transport.TenantDEKDecryptResponse{Version: 2})

	ctx := context.Background()
	keyReq := &transport.TenantDEKKeyRequest{TenantID: "acme", KeyName: "a&b"}
	ringReq := &transport.TenantDEKRequest{TenantID: "acme", KeyName: "a&b"}
	if k, err := rt.TenantDEKCreateKey(ctx, keyReq); err != nil || k.Name != "a&b" || k.CurrentVersion != 1 {
		t.Errorf("create = %+v, %v", k, err)
	}
	if l, err := rt.TenantDEKListKeys(ctx, &transport.TenantDEKRequest{TenantID: "acme"}); err != nil || len(l.Keys) != 1 || l.Keys[0].Name != "a&b" {
		t.Errorf("list = %+v, %v", l, err)
	}
	for verb, call := range map[string]func() (*transport.TenantDEKStatusResponse, error){
		"disable": func() (*transport.TenantDEKStatusResponse, error) { return rt.TenantDEKDisableKey(ctx, keyReq) },
		"destroy": func() (*transport.TenantDEKStatusResponse, error) { return rt.TenantDEKDestroyKey(ctx, keyReq) },
		"status":  func() (*transport.TenantDEKStatusResponse, error) { return rt.TenantDEKStatus(ctx, ringReq) },
		"rotate":  func() (*transport.TenantDEKStatusResponse, error) { return rt.TenantDEKRotate(ctx, ringReq) },
		"rewrap key": func() (*transport.TenantDEKStatusResponse, error) {
			return rt.TenantDEKRewrapKey(ctx, &transport.TenantDEKRewrapKeyRequest{TenantID: "acme", KeyName: "a&b", Version: 1})
		},
	} {
		if st, err := call(); err != nil || st.KeyName != "a&b" || st.CurrentVersion != 2 {
			t.Errorf("%s = %+v, %v", verb, st, err)
		}
	}
	if _, err := rt.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{TenantID: "acme", KeyName: "a&b"}); err != nil {
		t.Errorf("encrypt: %v", err)
	}
	if _, err := rt.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{TenantID: "acme", KeyName: "a&b"}); err != nil {
		t.Errorf("decrypt: %v", err)
	}
	if len(hits) != 9 {
		t.Errorf("routes reached = %v, want all 9", hits)
	}
}

// TestRESTDEK_RewrapKeySendsTheVersion: the key version to wrap again travels
// in the request body.
func TestRESTDEK_RewrapKeySendsTheVersion(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/dek/rewrap-key"), func(w http.ResponseWriter, r *http.Request) {
		var body transport.TenantDEKRewrapKeyRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.KeyName != "" || body.Version != 7 {
			t.Errorf("body = %+v, %v; want version 7 of the default keyring", body, err)
		}
		writeJSON(w, &transport.TenantDEKStatusResponse{TenantID: "acme", CurrentVersion: 8})
	})
	st, err := rt.TenantDEKRewrapKey(context.Background(), &transport.TenantDEKRewrapKeyRequest{Version: 7})
	if err != nil || st.CurrentVersion != 8 {
		t.Fatalf("TenantDEKRewrapKey = %+v, %v", st, err)
	}
}

func TestRESTDEK_ServerRefusalIsReturned(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/dek/retire"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		writeJSON(w, map[string]string{"error": "dek: cannot retire the current key version"})
	})
	if _, err := rt.TenantDEKRetire(context.Background(), &transport.TenantDEKRetireRequest{Version: 2}); err == nil {
		t.Fatal("a 409 must surface as an error")
	}
}

func TestRESTDEK_NilRequestAndClosed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	ctx := context.Background()
	var nre *transport.NilRequestError
	if _, err := rt.TenantDEKEncrypt(ctx, nil); !errors.As(err, &nre) {
		t.Errorf("nil encrypt: %v", err)
	}
	if _, err := rt.TenantDEKStatus(ctx, nil); !errors.As(err, &nre) {
		t.Errorf("nil status: %v", err)
	}
	named := func(req *transport.TenantDEKKeyRequest, list *transport.TenantDEKRequest, rewrap *transport.TenantDEKRewrapKeyRequest) map[string]error {
		errs := map[string]error{}
		_, errs["create"] = rt.TenantDEKCreateKey(ctx, req)
		_, errs["list"] = rt.TenantDEKListKeys(ctx, list)
		_, errs["disable"] = rt.TenantDEKDisableKey(ctx, req)
		_, errs["destroy"] = rt.TenantDEKDestroyKey(ctx, req)
		_, errs["rewrap key"] = rt.TenantDEKRewrapKey(ctx, rewrap)
		return errs
	}
	for op, err := range named(nil, nil, nil) {
		var nilErr *transport.NilRequestError
		if !errors.As(err, &nilErr) {
			t.Errorf("nil %s: %v", op, err)
		}
	}
	_ = rt.Close()
	for op, err := range named(&transport.TenantDEKKeyRequest{}, &transport.TenantDEKRequest{}, &transport.TenantDEKRewrapKeyRequest{}) {
		var closedErr *transport.ClosedError
		if !errors.As(err, &closedErr) {
			t.Errorf("%s after close: %v", op, err)
		}
	}
	var ce *transport.ClosedError
	if _, err := rt.TenantDEKStatus(ctx, &transport.TenantDEKRequest{}); !errors.As(err, &ce) {
		t.Errorf("status after close: %v", err)
	}
	if _, err := rt.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{}); !errors.As(err, &ce) {
		t.Errorf("rewrap after close: %v", err)
	}
}

// ===========================================================================
// Index transport tests (rest/transport_index.go)
// ===========================================================================

func TestRESTIndex_Create_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var captured indexCreateWireRequest
	rs.handle(exactPath(http.MethodPost, "/index/create"), func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&captured)
		writeJSON(w, &transport.OKResponse{Status: "ok"})
	})
	err := rt.IndexCreate(context.Background(), "idx", "email", transport.IndexConfig{Unique: true})
	if err != nil {
		t.Fatalf("IndexCreate: %v", err)
	}
	if captured.Name != "idx" || captured.FieldName != "email" || !captured.Unique {
		t.Errorf("captured = %+v", captured)
	}
}

func TestRESTIndex_Create_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.IndexCreate(context.Background(), "i", "f", transport.IndexConfig{})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTIndex_Drop_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var captured indexDropWireRequest
	rs.handle(exactPath(http.MethodPost, "/index/drop"), func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&captured)
		writeJSON(w, &transport.OKResponse{Status: "ok"})
	})
	if err := rt.IndexDrop(context.Background(), "idx"); err != nil {
		t.Fatalf("IndexDrop: %v", err)
	}
	if captured.Name != "idx" {
		t.Errorf("Name = %q", captured.Name)
	}
}

func TestRESTIndex_Drop_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.IndexDrop(context.Background(), "i")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTIndex_Query_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/index/query"), func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, indexQueryWireResponse{Keys: []string{"k1", "k2"}})
	})
	resp, err := rt.IndexQuery(context.Background(), "idx", "alice")
	if err != nil {
		t.Fatalf("IndexQuery: %v", err)
	}
	if len(resp.Keys) != 2 {
		t.Errorf("Keys = %+v", resp.Keys)
	}
}

func TestRESTIndex_Query_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/index/query"), func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "fail", http.StatusInternalServerError)
	})
	_, err := rt.IndexQuery(context.Background(), "idx", "v")
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTIndex_Query_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.IndexQuery(context.Background(), "i", "v")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTIndex_Scan_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/index/scan"), func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, indexScanWireResponse{
			Entries: map[string][]string{
				"a": {"k1"},
				"b": {"k2", "k3"},
			},
		})
	})
	resp, err := rt.IndexScan(context.Background(), "idx", spIdx("a"), spIdx("z"))
	if err != nil {
		t.Fatalf("IndexScan: %v", err)
	}
	if len(resp.Entries) != 2 {
		t.Errorf("Entries len = %d", len(resp.Entries))
	}
	// Verify sorted.
	if resp.Entries[0].Value != "a" {
		t.Errorf("first entry = %+v", resp.Entries[0])
	}
}

// TestRESTIndex_Scan_Body reads the body the server gets: a nil bound is absent
// from it and an empty one is present (go-qrdb#36).
func TestRESTIndex_Scan_Body(t *testing.T) {
	tests := []struct {
		name       string
		start, end *string
		want       string
	}{
		{"both", spIdx("a"), spIdx("z"), `{"index_name":"idx","start":"a","end":"z"}`},
		{"only start", spIdx("a"), nil, `{"index_name":"idx","start":"a"}`},
		{"only end", nil, spIdx("z"), `{"index_name":"idx","end":"z"}`},
		{"none", nil, nil, `{"index_name":"idx"}`},
		{"empty", spIdx(""), spIdx(""), `{"index_name":"idx","start":"","end":""}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt, rs, _ := newExtTransport(t)
			var body, query, contentType string
			rs.handle(exactPath(http.MethodPost, "/index/scan"), func(w http.ResponseWriter, r *http.Request) {
				b, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read body: %v", err)
				}
				body, query, contentType = string(b), r.URL.RawQuery, r.Header.Get("Content-Type")
				writeJSON(w, indexScanWireResponse{})
			})
			if _, err := rt.IndexScan(context.Background(), "idx", tt.start, tt.end); err != nil {
				t.Fatalf("IndexScan: %v", err)
			}
			if body != tt.want {
				t.Errorf("body = %s, want %s", body, tt.want)
			}
			if query != "" {
				t.Errorf("query = %q, want none", query)
			}
			if contentType != "application/json" {
				t.Errorf("Content-Type = %q", contentType)
			}
		})
	}
}

// TestRESTIndex_Scan_NonUTF8Bound proves that a bound JSON cannot carry is
// refused and not sent as another value.
func TestRESTIndex_Scan_NonUTF8Bound(t *testing.T) {
	for name, bounds := range map[string][2]*string{
		"start": {spIdx("a\xff"), nil},
		"end":   {nil, spIdx("a\xff")},
	} {
		t.Run(name, func(t *testing.T) {
			rt, rs, _ := newExtTransport(t)
			rs.handle(exactPath(http.MethodPost, "/index/scan"), func(w http.ResponseWriter, _ *http.Request) {
				t.Error("the request was sent")
				writeJSON(w, indexScanWireResponse{})
			})
			_, err := rt.IndexScan(context.Background(), "idx", bounds[0], bounds[1])
			var unsupported *transport.CapabilityUnsupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("expected CapabilityUnsupportedError, got %T: %v", err, err)
			}
			if !strings.Contains(unsupported.Message, name+" is not valid UTF-8") {
				t.Errorf("message = %q, want it to name %s", unsupported.Message, name)
			}
		})
	}
}

func TestRESTIndex_Scan_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/index/scan"), func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "fail", http.StatusInternalServerError)
	})
	_, err := rt.IndexScan(context.Background(), "i", spIdx("a"), spIdx("z"))
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTIndex_Scan_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.IndexScan(context.Background(), "i", spIdx("a"), spIdx("z"))
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTIndex_List_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/index/list"), func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, indexListWireResponse{Names: []string{"i1", "i2"}})
	})
	resp, err := rt.IndexList(context.Background())
	if err != nil {
		t.Fatalf("IndexList: %v", err)
	}
	if len(resp.Names) != 2 {
		t.Errorf("len = %d", len(resp.Names))
	}
}

func TestRESTIndex_List_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/index/list"), func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "fail", http.StatusInternalServerError)
	})
	_, err := rt.IndexList(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTIndex_List_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.IndexList(context.Background())
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func spIdx(s string) *string { return &s }
