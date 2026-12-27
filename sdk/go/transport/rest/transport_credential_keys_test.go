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
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestCredentialKeys_Routes(t *testing.T) {
	mux := http.NewServeMux()
	rewraps := 0
	mux.HandleFunc("POST /v1/credentials/rewrap-key", func(w http.ResponseWriter, _ *http.Request) {
		rewraps++
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/credentials/key-status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"wrappings":[{"replica_id":2,"tenant_id":"acme","wrapper":"kms","created_at":"2026-01-02T03:04:05.000000006Z"}]}`)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	rt := newWiredTransport(srv)
	if err := rt.RewrapCredentialKey(context.Background()); err != nil || rewraps != 1 {
		t.Fatalf("rewrap = %v after %d requests, want one", err, rewraps)
	}
	got, err := rt.CredentialKeyStatus(context.Background())
	if err != nil {
		t.Fatalf("key status: %v", err)
	}
	want := &transport.CredentialKeyStatusResponse{Wrappings: []transport.CredentialKeyWrapping{
		{ReplicaID: 2, TenantID: "acme", Wrapper: "kms", CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("key status = %+v, want %+v", got, want)
	}
}

func TestCredentialKeys_Refused(t *testing.T) {
	rt := newLifecycleTestTransport(t, &lifecycleServer{status: http.StatusForbidden})
	if err := rt.RewrapCredentialKey(context.Background()); err == nil {
		t.Fatal("rewrap hid the refusal")
	}
	if st, err := rt.CredentialKeyStatus(context.Background()); err == nil || st != nil {
		t.Fatalf("key status = %+v, %v; want the refusal", st, err)
	}
}
