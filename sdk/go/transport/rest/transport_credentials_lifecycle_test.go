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
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// lifecycleRequest is one request the lifecycle stand-in received.
type lifecycleRequest struct {
	method string
	path   string
	body   map[string]any
}

// lifecycleServer answers every lifecycle route: status (when non-zero)
// replaces the success answer, and describe is the Describe body.
type lifecycleServer struct {
	mu       sync.Mutex
	status   int
	describe string
	got      []lifecycleRequest
}

func (s *lifecycleServer) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		var body map[string]any
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("decode body %q: %v", raw, err)
			}
		}
		s.mu.Lock()
		s.got = append(s.got, lifecycleRequest{method: r.Method, path: r.URL.Path, body: body})
		status, describe := s.status, s.describe
		s.mu.Unlock()
		if status != 0 {
			http.Error(w, "credential not found: db-pass", status)
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/describe"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, describe)
		case strings.HasSuffix(r.URL.Path, "/metadata"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{}")
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
}

func newLifecycleTestTransport(t *testing.T, srv *lifecycleServer) *Transport {
	t.Helper()
	httpSrv := httptest.NewServer(srv.handler(t))
	t.Cleanup(httpSrv.Close)
	return newWiredTransport(httpSrv)
}

// restLifecycleCalls drives every lifecycle verb with a request named name.
func restLifecycleCalls(rt *Transport, name string) map[string]func() error {
	ctx := context.Background()
	return map[string]func() error{
		"CredentialSoftDelete": func() error {
			return rt.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: name})
		},
		"CredentialUndelete": func() error {
			return rt.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: name})
		},
		"CredentialDestroyVersions": func() error {
			return rt.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: name, Versions: []uint64{1, 2}})
		},
		"CredentialSetMetadata": func() error {
			return rt.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: name, Metadata: map[string]string{"owner": "ops"}})
		},
		"CredentialDescribe": func() error {
			resp, err := rt.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: name})
			if err != nil && resp != nil {
				return errors.New("CredentialDescribe returned a response with its error")
			}
			return err
		},
	}
}

func TestCredentialLifecycle_RoutesEachVerb(t *testing.T) {
	srv := &lifecycleServer{describe: `{"name":"db-pass","current_version":3,` +
		`"deleted_at":"2026-01-02T03:04:05Z","destroyed":[1],"metadata":{"owner":"ops"}}`}
	rt := newLifecycleTestTransport(t, srv)
	ctx := context.Background()

	for _, step := range []struct {
		call   func() error
		method string
		suffix string
	}{
		{func() error {
			return rt.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: "db-pass"})
		}, http.MethodPost, "/db-pass/soft-delete"},
		{func() error {
			return rt.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: "db-pass"})
		}, http.MethodPost, "/db-pass/undelete"},
		{func() error {
			return rt.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: "db-pass", Versions: []uint64{1, 2}})
		}, http.MethodPost, "/db-pass/destroy"},
		{func() error {
			return rt.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: "db-pass", Metadata: map[string]string{"owner": "ops"}})
		}, http.MethodPut, "/db-pass/metadata"},
	} {
		if err := step.call(); err != nil {
			t.Fatalf("%s %s: %v", step.method, step.suffix, err)
		}
		last := srv.got[len(srv.got)-1]
		if last.method != step.method || !strings.HasSuffix(last.path, step.suffix) {
			t.Fatalf("request = %s %s, want %s …%s", last.method, last.path, step.method, step.suffix)
		}
	}
	if got := srv.got[2].body["versions"]; !reflect.DeepEqual(got, []any{float64(1), float64(2)}) {
		t.Fatalf("destroy body versions = %v, want [1 2]", got)
	}
	if got := srv.got[3].body["metadata"]; !reflect.DeepEqual(got, map[string]any{"owner": "ops"}) {
		t.Fatalf("metadata body = %v, want owner ops", got)
	}

	got, err := rt.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: "db-pass"})
	if err != nil {
		t.Fatalf("CredentialDescribe: %v", err)
	}
	last := srv.got[len(srv.got)-1]
	if last.method != http.MethodGet || !strings.HasSuffix(last.path, "/db-pass/describe") {
		t.Fatalf("describe request = %s %s", last.method, last.path)
	}
	wantDeleted := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if got.Name != "db-pass" || got.CurrentVersion != 3 || got.DeletedAt == nil || !got.DeletedAt.Equal(wantDeleted) {
		t.Fatalf("Describe = %+v, want db-pass v3 deleted %v", got, wantDeleted)
	}
	if !reflect.DeepEqual(got.Destroyed, []uint64{1}) || got.Metadata["owner"] != "ops" {
		t.Fatalf("Describe = %+v, want destroyed [1] owner ops", got)
	}
}

func TestCredentialLifecycle_NotFoundIsKeyNotFound(t *testing.T) {
	rt := newLifecycleTestTransport(t, &lifecycleServer{status: http.StatusNotFound})
	for name, call := range restLifecycleCalls(rt, "db-pass") {
		var knf *transport.KeyNotFoundError
		if err := call(); !errors.As(err, &knf) {
			t.Errorf("%s = %T (%v); want *transport.KeyNotFoundError", name, err, err)
		}
	}
}

func TestCredentialLifecycle_ServerErrorIsARequestError(t *testing.T) {
	rt := newLifecycleTestTransport(t, &lifecycleServer{status: http.StatusInternalServerError})
	for name, call := range restLifecycleCalls(rt, "db-pass") {
		err := call()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusInternalServerError {
			t.Errorf("%s = %T (%v); want a RequestError with status 500", name, err, err)
		}
		if errors.As(err, new(*transport.KeyNotFoundError)) {
			t.Errorf("%s: a 500 was classified as not found", name)
		}
	}
}

func TestCredentialLifecycle_DescribeRefusesABadAnswer(t *testing.T) {
	rt := newLifecycleTestTransport(t, &lifecycleServer{describe: `{"name":`})
	resp, err := rt.CredentialDescribe(context.Background(), &transport.CredentialDescribeRequest{Name: "db-pass"})
	if err == nil || resp != nil {
		t.Fatalf("CredentialDescribe = %+v, %v; want a decode error and no response", resp, err)
	}
	if errors.As(err, new(*transport.KeyNotFoundError)) {
		t.Fatalf("a decode failure was classified as not found: %v", err)
	}
}

func TestCredentialLifecycle_RefusesAnEmptyName(t *testing.T) {
	srv := &lifecycleServer{}
	rt := newLifecycleTestTransport(t, srv)
	for name, call := range restLifecycleCalls(rt, "") {
		err := call()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.Method != name {
			t.Errorf("%s = %v; want a RequestError naming %s", name, err, name)
		}
		if !errors.As(err, new(*emptyCredentialNameError)) {
			t.Errorf("%s = %v; want *emptyCredentialNameError inside", name, err)
		}
	}
	if len(srv.got) != 0 {
		t.Fatalf("an empty name reached the server: %v", srv.got)
	}
}

func TestCredentialLifecycle_RefusesANilRequest(t *testing.T) {
	srv := &lifecycleServer{}
	rt := newLifecycleTestTransport(t, srv)
	ctx := context.Background()
	calls := map[string]func() error{
		"CredentialSoftDelete":      func() error { return rt.CredentialSoftDelete(ctx, nil) },
		"CredentialUndelete":        func() error { return rt.CredentialUndelete(ctx, nil) },
		"CredentialDestroyVersions": func() error { return rt.CredentialDestroyVersions(ctx, nil) },
		"CredentialSetMetadata":     func() error { return rt.CredentialSetMetadata(ctx, nil) },
		"CredentialDescribe": func() error {
			_, err := rt.CredentialDescribe(ctx, nil)
			return err
		},
	}
	for name, call := range calls {
		err := call()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.Method != name {
			t.Errorf("%s = %v; want a RequestError naming %s", name, err, name)
		}
		if !errors.As(err, new(*nilRequestError)) {
			t.Errorf("%s = %v; want *nilRequestError inside", name, err)
		}
	}
	if len(srv.got) != 0 {
		t.Fatalf("a nil request reached the server: %v", srv.got)
	}
}

func TestCredentialLifecycle_RefusesOnceClosed(t *testing.T) {
	srv := &lifecycleServer{}
	rt := newLifecycleTestTransport(t, srv)
	if err := rt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for name, call := range restLifecycleCalls(rt, "db-pass") {
		if err := call(); !errors.As(err, new(*transport.ClosedError)) {
			t.Errorf("%s = %v; want *transport.ClosedError", name, err)
		}
	}
	if len(srv.got) != 0 {
		t.Fatalf("a closed transport reached the server: %v", srv.got)
	}
}
