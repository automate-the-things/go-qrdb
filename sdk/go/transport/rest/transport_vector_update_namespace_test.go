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
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestRESTUpdateNamespace_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var got transport.UpdateNamespaceRequest
	rs.handle(func(r *http.Request) bool { return r.URL.Path == "/vector/namespace/update" }, func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, map[string]interface{}{"namespace": "ns", "requires_rebuild": true, "timestamp": 9, "success": true})
	})

	resp, err := rt.UpdateNamespace(context.Background(), &transport.UpdateNamespaceRequest{
		Namespace:   "ns",
		IndexConfig: map[string]string{"ef_search": "128"},
		Metadata:    map[string]interface{}{"owner": "search"},
	})
	if err != nil {
		t.Fatalf("UpdateNamespace: %v", err)
	}
	if !resp.Success || !resp.RequiresRebuild || resp.Timestamp != 9 {
		t.Fatalf("resp = %+v", resp)
	}
	if got.Namespace != "ns" || got.IndexConfig["ef_search"] != "128" || got.Metadata["owner"] != "search" {
		t.Fatalf("server saw %+v", got)
	}
}

// TestRESTUpdateNamespace_TypedRefusals proves the REST client rebuilds the
// vector refusals from the error body's code, so a missing namespace is not
// read as a missing key.
func TestRESTUpdateNamespace_TypedRefusals(t *testing.T) {
	cases := map[string]struct {
		status int
		body   transport.ErrorResponse
		check  func(error) bool
	}{
		"missing namespace": {
			status: http.StatusNotFound,
			body: transport.ErrorResponse{
				Error: "namespace not found", Code: transport.ReasonVectorNamespaceNotFound,
				Metadata: (&transport.NamespaceNotFoundError{Namespace: "missing"}).Metadata(),
			},
			check: func(err error) bool {
				nf, ok := errors.AsType[*transport.NamespaceNotFoundError](err)
				return ok && nf.Namespace == "missing"
			},
		},
		"dimension mismatch": {
			status: http.StatusBadRequest,
			body: transport.ErrorResponse{
				Error: "dimension mismatch", Code: transport.ReasonVectorDimensionMismatch,
				Metadata: (&transport.DimensionMismatchError{Expected: 4, Got: 8}).Metadata(),
			},
			check: func(err error) bool {
				dm, ok := errors.AsType[*transport.DimensionMismatchError](err)
				return ok && dm.Expected == 4 && dm.Got == 8
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rt, rs, _ := newExtTransport(t)
			rs.handle(func(*http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(tc.body)
			})
			_, err := rt.UpdateNamespace(context.Background(), &transport.UpdateNamespaceRequest{Namespace: "missing"})
			if !tc.check(err) {
				t.Fatalf("err = %v (%T), want the typed refusal", err, err)
			}
		})
	}
}

func TestRESTUpdateNamespace_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	if err := rt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, err := rt.UpdateNamespace(context.Background(), &transport.UpdateNamespaceRequest{Namespace: "ns"})
	if _, ok := errors.AsType[*transport.ClosedError](err); !ok {
		t.Fatalf("err = %v, want *ClosedError", err)
	}
}
