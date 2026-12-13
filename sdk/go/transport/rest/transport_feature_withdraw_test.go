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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// featureWithdrawServer serves POST /admin/features/withdraw the way the REST
// server does, recording every request's feature. status, when not 200,
// makes every call fail with it and refusal as the error body; body replaces
// the encoded response.
func featureWithdrawServer(t *testing.T, status int, refusal *transport.ErrorResponse, body string) (*httptest.Server, *[]string) {
	t.Helper()
	var (
		mu       sync.Mutex
		features []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/health" {
			_ = json.NewEncoder(w).Encode(transport.HealthResponse{Status: "ok"})
			return
		}
		if r.URL.Path != "/admin/features/withdraw" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var req transport.FeatureWithdrawRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		features = append(features, req.Feature)
		if status != http.StatusOK {
			w.WriteHeader(status)
			if refusal != nil {
				_ = json.NewEncoder(w).Encode(refusal)
				return
			}
			_, _ = w.Write([]byte(`{"error":"refused"}`))
			return
		}
		if body != "" {
			_, _ = w.Write([]byte(body))
			return
		}
		_ = json.NewEncoder(w).Encode(transport.FeatureWithdrawal{
			NodeID: "node-a", Feature: req.Feature, Decision: "withdrawn", WithdrawnBy: []uint64{1, 2},
		})
	}))
	t.Cleanup(srv.Close)
	return srv, &features
}

func TestWithdrawFeature_PostsTheFeature(t *testing.T) {
	srv, features := featureWithdrawServer(t, http.StatusOK, nil, "")
	rt := newTestTransport(t, srv.URL)
	defer rt.Close()

	got, err := rt.WithdrawFeature(context.Background(), "example-feature")
	if err != nil {
		t.Fatalf("WithdrawFeature: %v", err)
	}
	if got.NodeID != "node-a" || got.Feature != "example-feature" || got.Decision != "withdrawn" || !slices.Equal(got.WithdrawnBy, []uint64{1, 2}) {
		t.Fatalf("WithdrawFeature = %+v, want node-a example-feature withdrawn [1 2]", got)
	}
	if !slices.Equal(*features, []string{"example-feature"}) {
		t.Fatalf("features sent = %q, want [example-feature]", *features)
	}
}

// Each withdrawal refusal reaches the caller as a RequestError whose reason
// and metadata rebuild the typed featuregate error.
func TestWithdrawFeature_CarriesTheRefusals(t *testing.T) {
	cases := []struct {
		status  int
		want    error
		reason  string
		rebuild func(map[string]string) error
	}{
		{http.StatusPreconditionFailed, &featuregate.WithdrawActivatedError{Feature: "example-feature"}, featuregate.ReasonWithdrawActivated,
			func(md map[string]string) error { return featuregate.WithdrawActivatedFromMetadata(md) }},
		{http.StatusBadRequest, &featuregate.UnknownFeatureError{Feature: "example-feature"}, featuregate.ReasonUnknownFeature,
			func(md map[string]string) error { return featuregate.UnknownFeatureFromMetadata(md) }},
	}
	for _, c := range cases {
		srv, _ := featureWithdrawServer(t, c.status, &transport.ErrorResponse{
			Error: c.want.Error(), Code: c.reason, Metadata: map[string]string{"feature": "example-feature"},
		}, "")
		rt := newTestTransport(t, srv.URL)
		_, err := rt.WithdrawFeature(context.Background(), "example-feature")
		_ = rt.Close()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.Reason != c.reason || reqErr.StatusCode != c.status {
			t.Fatalf("WithdrawFeature = %v; want a %d RequestError of reason %s", err, c.status, c.reason)
		}
		if got := c.rebuild(reqErr.Metadata); got.Error() != c.want.Error() {
			t.Fatalf("metadata rebuilds %v, want %v", got, c.want)
		}
	}
}

func TestWithdrawFeature_Failures(t *testing.T) {
	ctx := context.Background()
	for _, status := range []int{http.StatusForbidden, http.StatusNotImplemented} {
		srv, _ := featureWithdrawServer(t, status, nil, "")
		rt := newTestTransport(t, srv.URL)
		if _, err := rt.WithdrawFeature(ctx, "example-feature"); err == nil {
			t.Fatalf("WithdrawFeature answered %d succeeded", status)
		}
		_ = rt.Close()
	}

	srv, _ := featureWithdrawServer(t, http.StatusOK, nil, "{not json")
	rt := newTestTransport(t, srv.URL)
	if _, err := rt.WithdrawFeature(ctx, "example-feature"); err == nil {
		t.Fatal("an undecodable answer was accepted")
	}
	_ = rt.Close()
	var closed *transport.ClosedError
	if _, err := rt.WithdrawFeature(ctx, "example-feature"); !errors.As(err, &closed) {
		t.Fatalf("WithdrawFeature on a closed transport = %v, want *transport.ClosedError", err)
	}
}
