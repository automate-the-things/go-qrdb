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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// jsonRoute is one request the JSON stand-in received.
type jsonRoute struct {
	method string
	path   string
	query  string
}

// jsonServer answers every route with status (200 when zero) and answer,
// recording each request.
type jsonServer struct {
	mu     sync.Mutex
	status int
	answer string
	got    []jsonRoute
}

func (s *jsonServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		s.mu.Lock()
		s.got = append(s.got, jsonRoute{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery})
		status, answer := s.status, s.answer
		s.mu.Unlock()
		if status != 0 {
			http.Error(w, "no such thing", status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, answer)
	})
}

func (s *jsonServer) routes() []jsonRoute {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]jsonRoute(nil), s.got...)
}

func newJSONTestTransport(t *testing.T, srv *jsonServer) *Transport {
	t.Helper()
	httpSrv := httptest.NewServer(srv.handler())
	t.Cleanup(httpSrv.Close)
	return newWiredTransport(httpSrv)
}

// jsonVerb is a verb, the route it must take, and a call returning whether
// a non-nil result came back.
type jsonVerb struct {
	method string
	path   string
	call   func() (bool, error)
}

func restJSONVerbs(rt *Transport) map[string]jsonVerb {
	ctx := context.Background()
	return map[string]jsonVerb{
		"VlogCreate": {http.MethodPost, "/vlog/log", func() (bool, error) {
			r, err := rt.VlogCreate(ctx, &vlogwire.CreateRequest{})
			return r != nil, err
		}},
		"VlogList": {http.MethodGet, "/vlog/logs", func() (bool, error) {
			r, err := rt.VlogList(ctx, nil)
			return r != nil, err
		}},
		"VlogAppend": {http.MethodPost, "/vlog/append", func() (bool, error) {
			r, err := rt.VlogAppend(ctx, &vlogwire.AppendRequest{})
			return r != nil, err
		}},
		"VlogGet": {http.MethodGet, "/vlog/entries", func() (bool, error) {
			r, err := rt.VlogGet(ctx, &vlogwire.GetRequest{Log: "audit", From: 2, Limit: 5})
			return r != nil, err
		}},
		"VlogProveInclusion": {http.MethodGet, "/vlog/proof/inclusion", func() (bool, error) {
			r, err := rt.VlogProveInclusion(ctx, &vlogwire.InclusionRequest{Log: "audit", Index: 1, Size: 4})
			return r != nil, err
		}},
		"VlogProveConsistency": {http.MethodGet, "/vlog/proof/consistency", func() (bool, error) {
			r, err := rt.VlogProveConsistency(ctx, &vlogwire.ConsistencyRequest{Log: "audit", Size1: 2, Size2: 4})
			return r != nil, err
		}},
		"VlogHead": {http.MethodGet, "/vlog/head", func() (bool, error) {
			r, err := rt.VlogHead(ctx, &vlogwire.HeadRequest{Log: "audit", Cosigned: true})
			return r != nil, err
		}},
		"VlogSignHead": {http.MethodPost, "/vlog/head/sign", func() (bool, error) {
			r, err := rt.VlogSignHead(ctx, &vlogwire.LogRequest{Log: "audit"})
			return r != nil, err
		}},
		"VlogWatchCreate": {http.MethodPost, "/vlog/watch", func() (bool, error) {
			r, err := rt.VlogWatchCreate(ctx, &vlogwire.WatchCreateRequest{})
			return r != nil, err
		}},
		"VlogWatchList": {http.MethodGet, "/vlog/watches", func() (bool, error) {
			r, err := rt.VlogWatchList(ctx, &vlogwire.WatchListRequest{})
			return r != nil, err
		}},
		"VlogWatchDelete": {http.MethodPost, "/vlog/watch/delete", func() (bool, error) {
			r, err := rt.VlogWatchDelete(ctx, &vlogwire.WatchDeleteRequest{})
			return r != nil, err
		}},
		"VlogCosign": {http.MethodPost, "/vlog/cosign", func() (bool, error) {
			r, err := rt.VlogCosign(ctx, &vlogwire.CosignRequest{})
			return r != nil, err
		}},
		"VlogAddCosignatures": {http.MethodPost, "/vlog/cosignatures", func() (bool, error) {
			r, err := rt.VlogAddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{})
			return r != nil, err
		}},
		"VlogRotateKey": {http.MethodPost, "/vlog/key/rotate", func() (bool, error) {
			r, err := rt.VlogRotateKey(ctx, &vlogwire.RotateKeyRequest{})
			return r != nil, err
		}},
		"VlogExpireBodies": {http.MethodPost, "/vlog/expire", func() (bool, error) {
			r, err := rt.VlogExpireBodies(ctx, &vlogwire.ExpireRequest{})
			return r != nil, err
		}},
		"ActivatePending": {http.MethodPost, "/users/7/activate", func() (bool, error) {
			r, err := rt.ActivatePending(ctx, 7)
			return r != nil, err
		}},
		"ActivateWithCertBinding": {http.MethodPost, "/users/7/activate-with-cert-binding", func() (bool, error) {
			r, err := rt.ActivateWithCertBinding(ctx, 7, "thumb", 0)
			return r != nil, err
		}},
		"ListPermissionCatalog": {http.MethodGet, "/permissions/catalog", func() (bool, error) {
			r, err := rbacEndpoints{t: rt}.ListPermissionCatalog(ctx)
			return r != nil, err
		}},
	}
}

func TestRESTJSONVerbs_RouteAndDecode(t *testing.T) {
	srv := &jsonServer{answer: `{"permissions":[]}`}
	rt := newJSONTestTransport(t, srv)
	for name, verb := range restJSONVerbs(rt) {
		gotResult, err := verb.call()
		if err != nil || !gotResult {
			t.Errorf("%s = %v, %v; want a result and no error", name, gotResult, err)
			continue
		}
		routes := srv.routes()
		last := routes[len(routes)-1]
		if last.method != verb.method || !hasPathSuffix(last.path, verb.path) {
			t.Errorf("%s request = %s %s, want %s …%s", name, last.method, last.path, verb.method, verb.path)
		}
		if name == "VlogGet" && last.query != "from=2&limit=5&log=audit" {
			t.Errorf("VlogGet query = %q, want from=2&limit=5&log=audit", last.query)
		}
		if name == "VlogHead" && last.query != "cosigned=true&log=audit" {
			t.Errorf("VlogHead query = %q, want cosigned=true&log=audit", last.query)
		}
	}
	if rt.PermissionClient() == nil {
		t.Fatal("PermissionClient returned nil")
	}
}

func hasPathSuffix(path, suffix string) bool {
	return len(path) >= len(suffix) && path[len(path)-len(suffix):] == suffix
}

func TestRESTJSONVerbs_ServerError(t *testing.T) {
	rt := newJSONTestTransport(t, &jsonServer{status: http.StatusInternalServerError})
	for name, verb := range restJSONVerbs(rt) {
		gotResult, err := verb.call()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusInternalServerError || gotResult {
			t.Errorf("%s = %v, %v; want a RequestError with status 500 and no result", name, gotResult, err)
		}
	}
}

func TestRESTJSONVerbs_NotFound(t *testing.T) {
	rt := newJSONTestTransport(t, &jsonServer{status: http.StatusNotFound})
	for name, verb := range restJSONVerbs(rt) {
		gotResult, err := verb.call()
		if err == nil || gotResult {
			t.Errorf("%s = %v, %v; want the not-found refusal and no result", name, gotResult, err)
		}
	}
}

func TestRESTJSONVerbs_RefuseOnceClosed(t *testing.T) {
	srv := &jsonServer{}
	rt := newJSONTestTransport(t, srv)
	if err := rt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for name, verb := range restJSONVerbs(rt) {
		gotResult, err := verb.call()
		if !errors.As(err, new(*transport.ClosedError)) || gotResult {
			t.Errorf("%s = %v, %v; want *transport.ClosedError and no result", name, gotResult, err)
		}
	}
	if got := srv.routes(); len(got) != 0 {
		t.Fatalf("a closed transport reached the server: %v", got)
	}
}

func TestRESTVlog_RefusesANilRequest(t *testing.T) {
	srv := &jsonServer{}
	rt := newJSONTestTransport(t, srv)
	ctx := context.Background()
	calls := map[string]func() error{
		"VlogCreate":           func() error { _, err := rt.VlogCreate(ctx, nil); return err },
		"VlogAppend":           func() error { _, err := rt.VlogAppend(ctx, nil); return err },
		"VlogGet":              func() error { _, err := rt.VlogGet(ctx, nil); return err },
		"VlogProveInclusion":   func() error { _, err := rt.VlogProveInclusion(ctx, nil); return err },
		"VlogProveConsistency": func() error { _, err := rt.VlogProveConsistency(ctx, nil); return err },
		"VlogHead":             func() error { _, err := rt.VlogHead(ctx, nil); return err },
		"VlogSignHead":         func() error { _, err := rt.VlogSignHead(ctx, nil); return err },
		"VlogAddCosignatures":  func() error { _, err := rt.VlogAddCosignatures(ctx, nil); return err },
		"VlogWatchCreate":      func() error { _, err := rt.VlogWatchCreate(ctx, nil); return err },
		"VlogWatchList":        func() error { _, err := rt.VlogWatchList(ctx, nil); return err },
		"VlogWatchDelete":      func() error { _, err := rt.VlogWatchDelete(ctx, nil); return err },
		"VlogCosign":           func() error { _, err := rt.VlogCosign(ctx, nil); return err },
		"VlogRotateKey":        func() error { _, err := rt.VlogRotateKey(ctx, nil); return err },
		"VlogExpireBodies":     func() error { _, err := rt.VlogExpireBodies(ctx, nil); return err },
	}
	for name, call := range calls {
		err := call()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.Method != name || !errors.As(err, new(*transport.NilRequestError)) {
			t.Errorf("%s(nil) = %v; want a NilRequestError naming %s", name, err, name)
		}
	}
	if got := srv.routes(); len(got) != 0 {
		t.Fatalf("a nil request reached the server: %v", got)
	}
}
