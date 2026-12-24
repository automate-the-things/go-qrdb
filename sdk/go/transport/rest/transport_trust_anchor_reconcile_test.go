// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rest

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// trustAnchorVerbs drives each trust-anchor verb for tenant t1.
func trustAnchorVerbs(rt *Transport) map[string]jsonVerb {
	ctx := context.Background()
	return map[string]jsonVerb{
		"AddTrustAnchors": {http.MethodPost, "/v1/tenants/t1/trust-anchors", func() (bool, error) {
			r, err := rt.AddTrustAnchors(ctx, &transport.AddTrustAnchorsRequest{TenantID: "t1"})
			return r != nil, err
		}},
		"ListTrustAnchors": {http.MethodGet, "/v1/tenants/t1/trust-anchors", func() (bool, error) {
			r, err := rt.ListTrustAnchors(ctx, "t1")
			return r != nil, err
		}},
		"RemoveTrustAnchor": {http.MethodDelete, "/v1/tenants/t1/trust-anchors/fp1", func() (bool, error) {
			return true, rt.RemoveTrustAnchor(ctx, "t1", "fp1")
		}},
	}
}

func TestRESTTrustAnchors_RouteAndDecode(t *testing.T) {
	srv := &jsonServer{answer: `{}`}
	rt := newJSONTestTransport(t, srv)
	for name, verb := range trustAnchorVerbs(rt) {
		gotResult, err := verb.call()
		if err != nil || !gotResult {
			t.Errorf("%s = %v, %v; want a result and no error", name, gotResult, err)
			continue
		}
		routes := srv.routes()
		last := routes[len(routes)-1]
		if last.method != verb.method || last.path != verb.path {
			t.Errorf("%s request = %s %s, want %s %s", name, last.method, last.path, verb.method, verb.path)
		}
	}
}

func TestRESTTrustAnchors_ServerError(t *testing.T) {
	rt := newJSONTestTransport(t, &jsonServer{status: http.StatusInternalServerError})
	for name, verb := range trustAnchorVerbs(rt) {
		_, err := verb.call()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusInternalServerError {
			t.Errorf("%s = %v; want a RequestError with status 500", name, err)
		}
	}
}

func TestRESTTrustAnchors_NotFound(t *testing.T) {
	rt := newJSONTestTransport(t, &jsonServer{status: http.StatusNotFound})
	for name, verb := range trustAnchorVerbs(rt) {
		if _, err := verb.call(); err == nil {
			t.Errorf("%s: a 404 came back without an error", name)
		}
	}
}

func TestRESTTrustAnchors_RefuseOnceClosed(t *testing.T) {
	srv := &jsonServer{}
	rt := newJSONTestTransport(t, srv)
	if err := rt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for name, verb := range trustAnchorVerbs(rt) {
		if _, err := verb.call(); !errors.As(err, new(*transport.ClosedError)) {
			t.Errorf("%s = %v; want *transport.ClosedError", name, err)
		}
	}
	if got := srv.routes(); len(got) != 0 {
		t.Fatalf("a closed transport reached the server: %v", got)
	}
}

func TestRESTReconcileDeletedTenants_Answers(t *testing.T) {
	ctx := context.Background()

	srv := &jsonServer{answer: `{}`}
	got, err := newJSONTestTransport(t, srv).ReconcileDeletedTenants(ctx)
	if err != nil || got == nil {
		t.Fatalf("ReconcileDeletedTenants = %v, %v; want an empty report", got, err)
	}
	if routes := srv.routes(); len(routes) != 1 || routes[0].method != http.MethodPost || routes[0].path != "/v1/tenants/deleted/reconcile" {
		t.Fatalf("requests = %v; want one POST /v1/tenants/deleted/reconcile", routes)
	}

	got, err = newJSONTestTransport(t, &jsonServer{status: http.StatusInternalServerError}).ReconcileDeletedTenants(ctx)
	if err == nil || got != nil {
		t.Fatalf("500: ReconcileDeletedTenants = %v, %v; want the server's refusal", got, err)
	}

	got, err = newJSONTestTransport(t, &jsonServer{answer: `{`}).ReconcileDeletedTenants(ctx)
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.Method != "ReconcileDeletedTenants" || !errors.As(err, new(*jsonDecodeError)) || got != nil {
		t.Fatalf("bad answer: ReconcileDeletedTenants = %v, %v; want a jsonDecodeError naming it", got, err)
	}

	closedSrv := &jsonServer{}
	closed := newJSONTestTransport(t, closedSrv)
	if err := closed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got, err := closed.ReconcileDeletedTenants(ctx); !errors.As(err, new(*transport.ClosedError)) || got != nil {
		t.Fatalf("closed: ReconcileDeletedTenants = %v, %v; want *transport.ClosedError", got, err)
	}
	if routes := closedSrv.routes(); len(routes) != 0 {
		t.Fatalf("a closed transport reached the server: %v", routes)
	}
}

func TestWireLeaseToTransport(t *testing.T) {
	if got := wireLeaseToTransport(nil); got != nil {
		t.Fatalf("wireLeaseToTransport(nil) = %+v, want nil", got)
	}
	got := wireLeaseToTransport(&leaseWireResponse{ID: 9, TTL: 30, GrantedTTL: 60, RemainingTTL: 12, Keys: []string{"a", "b"}})
	want := &transport.LeaseInfo{ID: 9, TTL: 30, GrantedTTL: 60, RemainingTTL: 12, Keys: [][]byte{[]byte("a"), []byte("b")}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("wireLeaseToTransport = %+v, want %+v", got, want)
	}
	if got := wireLeaseToTransport(&leaseWireResponse{ID: 1}); got == nil || got.Keys != nil {
		t.Fatalf("keyless lease = %+v, want nil Keys", got)
	}
}
