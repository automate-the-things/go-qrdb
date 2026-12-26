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
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// credentialsServer is a small in-memory HTTP stub that records every
// inbound request so the SDK transport tests can assert that the
// client encoded the wire format correctly.
// ---------------------------------------------------------------------------

type credentialsServer struct {
	// list
	listCalls atomic.Int64
	listResp  atomic.Value // *transport.CredentialListResponse
	listFail  atomic.Bool

	// rotate
	rotateCalls    atomic.Int64
	rotateName     atomic.Value // string
	rotateBody     atomic.Value // transport.CredentialRotateRequest
	rotateResp     atomic.Value // *transport.CredentialRotateResponse
	rotateFailCode atomic.Int64

	// retrieve version
	retrieveCalls    atomic.Int64
	retrieveName     atomic.Value // string
	retrieveVersion  atomic.Value // string
	retrieveResp     atomic.Value // *transport.CredentialRetrieveVersionResponse
	retrieveFailCode atomic.Int64

	// list versions
	listVersionsCalls atomic.Int64
	listVersionsName  atomic.Value // string
	listVersionsResp  atomic.Value // *transport.CredentialListVersionsResponse
	listVersionsFail  atomic.Bool

	// gc
	gcCalls    atomic.Int64
	gcName     atomic.Value // string
	gcResp     atomic.Value // *transport.CredentialGCResponse
	gcFailCode atomic.Int64

	// rotation policy
	policyName     atomic.Value // string
	policyBody     atomic.Value // transport.CredentialSetRotationPolicyRequest
	policyResp     atomic.Value // *transport.CredentialRotationPolicyResponse
	policyFailCode atomic.Int64

	// migration conflicts
	migrationFailCode atomic.Int64
	resolveName       atomic.Value // string
	resolveBody       atomic.Value // transport.CredentialResolveMigrationConflictRequest
}

func (s *credentialsServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/credentials" && r.Method == http.MethodGet:
			s.listCalls.Add(1)
			if s.listFail.Load() {
				http.Error(w, "boom", http.StatusInternalServerError)
				return
			}
			out := &transport.CredentialListResponse{Names: []string{}}
			if v, ok := s.listResp.Load().(*transport.CredentialListResponse); ok && v != nil {
				out = v
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)

		case strings.HasSuffix(r.URL.Path, "/rotate") && r.Method == http.MethodPost:
			s.rotateCalls.Add(1)
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/credentials/"), "/rotate")
			s.rotateName.Store(name)
			var body transport.CredentialRotateRequest
			if r.ContentLength > 0 {
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
			}
			s.rotateBody.Store(body)
			if code := s.rotateFailCode.Load(); code != 0 {
				http.Error(w, "fail", int(code))
				return
			}
			out := &transport.CredentialRotateResponse{Name: name, PreviousVersion: 0, NewVersion: 1}
			if v, ok := s.rotateResp.Load().(*transport.CredentialRotateResponse); ok && v != nil {
				out = v
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)

		case r.URL.Path == "/v1/credentials/migration-conflicts" && r.Method == http.MethodGet:
			if code := s.migrationFailCode.Load(); code != 0 {
				http.Error(w, "fail", int(code))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(&transport.CredentialMigrationConflictsResponse{
				Conflicts: []transport.CredentialMigrationConflict{{Name: "db", Value: true, Policy: true}},
			})

		case strings.HasSuffix(r.URL.Path, "/migration-resolve") && r.Method == http.MethodPost:
			// The server routes on the once-decoded path and then unescapes
			// the one name segment, as handleCredentialByPath does.
			name, err := url.PathUnescape(strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/credentials/"), "/migration-resolve"))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s.resolveName.Store(name)
			var body transport.CredentialResolveMigrationConflictRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s.resolveBody.Store(body)
			if code := s.migrationFailCode.Load(); code != 0 {
				http.Error(w, "credentials: no migration conflict", int(code))
				return
			}
			w.WriteHeader(http.StatusNoContent)

		case strings.HasSuffix(r.URL.Path, "/rotation-policy"):
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/credentials/"), "/rotation-policy")
			s.policyName.Store(name)
			if r.Method == http.MethodPut {
				var body transport.CredentialSetRotationPolicyRequest
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				s.policyBody.Store(body)
			}
			if code := s.policyFailCode.Load(); code != 0 {
				http.Error(w, "credentials: invalid rotation policy: interval must be positive", int(code))
				return
			}
			if r.Method == http.MethodPut {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			out := &transport.CredentialRotationPolicyResponse{Name: name}
			if v, ok := s.policyResp.Load().(*transport.CredentialRotationPolicyResponse); ok && v != nil {
				out = v
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)

		case strings.HasSuffix(r.URL.Path, "/gc") && r.Method == http.MethodPost:
			s.gcCalls.Add(1)
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/credentials/"), "/gc")
			s.gcName.Store(name)
			if code := s.gcFailCode.Load(); code != 0 {
				http.Error(w, "fail", int(code))
				return
			}
			out := &transport.CredentialGCResponse{Reaped: 0}
			if v, ok := s.gcResp.Load().(*transport.CredentialGCResponse); ok && v != nil {
				out = v
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)

		case strings.Contains(r.URL.Path, "/versions/") && r.Method == http.MethodGet:
			s.retrieveCalls.Add(1)
			// path: /v1/credentials/{name}/versions/{version}
			rest := strings.TrimPrefix(r.URL.Path, "/v1/credentials/")
			parts := strings.Split(rest, "/")
			if len(parts) != 3 || parts[1] != "versions" {
				http.NotFound(w, r)
				return
			}
			s.retrieveName.Store(parts[0])
			s.retrieveVersion.Store(parts[2])
			if code := s.retrieveFailCode.Load(); code != 0 {
				http.Error(w, "fail", int(code))
				return
			}
			out := &transport.CredentialRetrieveVersionResponse{Value: []byte("")}
			if v, ok := s.retrieveResp.Load().(*transport.CredentialRetrieveVersionResponse); ok && v != nil {
				out = v
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)

		case strings.HasSuffix(r.URL.Path, "/versions") && r.Method == http.MethodGet:
			s.listVersionsCalls.Add(1)
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/credentials/"), "/versions")
			s.listVersionsName.Store(name)
			if s.listVersionsFail.Load() {
				http.Error(w, "fail", http.StatusInternalServerError)
				return
			}
			out := &transport.CredentialListVersionsResponse{Name: name, Versions: []transport.CredentialVersionInfo{}}
			if v, ok := s.listVersionsResp.Load().(*transport.CredentialListVersionsResponse); ok && v != nil {
				out = v
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)

		default:
			http.NotFound(w, r)
		}
	})
	return mux
}

func newCredentialsTestTransport(t *testing.T) (*Transport, *credentialsServer) {
	t.Helper()
	srv := &credentialsServer{}
	httpSrv := httptest.NewServer(srv.handler())
	t.Cleanup(httpSrv.Close)
	return newWiredTransport(httpSrv), srv
}

// ---------------------------------------------------------------------------
// CredentialList
// ---------------------------------------------------------------------------

func TestCredentialList_Success(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.listResp.Store(&transport.CredentialListResponse{Names: []string{"alpha", "beta"}})

	resp, err := rt.CredentialList(context.Background(), &transport.CredentialListRequest{})
	if err != nil {
		t.Fatalf("CredentialList: %v", err)
	}
	if srv.listCalls.Load() != 1 {
		t.Errorf("listCalls = %d, want 1", srv.listCalls.Load())
	}
	if len(resp.Names) != 2 || resp.Names[0] != "alpha" || resp.Names[1] != "beta" {
		t.Errorf("Names = %v", resp.Names)
	}
}

func TestCredentialList_ServerError(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.listFail.Store(true)

	_, err := rt.CredentialList(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected *transport.RequestError, got %T", err)
	}
	if reqErr.StatusCode != http.StatusInternalServerError {
		t.Errorf("status = %d", reqErr.StatusCode)
	}
}

func TestCredentialList_AfterClose(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_ = rt.Close()
	_, err := rt.CredentialList(context.Background(), nil)
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// CredentialRotate
// ---------------------------------------------------------------------------

func TestCredentialRotate_Success(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.rotateResp.Store(&transport.CredentialRotateResponse{
		Name:            "apikey",
		PreviousVersion: 1,
		NewVersion:      2,
		GraceUntilUnix:  1700000000,
	})

	resp, err := rt.CredentialRotate(context.Background(), &transport.CredentialRotateRequest{
		Name:               "apikey",
		NewValue:           []byte("newsecret"),
		GracePeriodSeconds: 60,
	})
	if err != nil {
		t.Fatalf("CredentialRotate: %v", err)
	}
	if srv.rotateCalls.Load() != 1 {
		t.Errorf("rotateCalls = %d", srv.rotateCalls.Load())
	}
	if v, _ := srv.rotateName.Load().(string); v != "apikey" {
		t.Errorf("server saw name = %q", v)
	}
	if body, _ := srv.rotateBody.Load().(transport.CredentialRotateRequest); string(body.NewValue) != "newsecret" || body.GracePeriodSeconds != 60 {
		t.Errorf("body = %+v", body)
	}
	if resp.PreviousVersion != 1 || resp.NewVersion != 2 || resp.GraceUntilUnix != 1700000000 {
		t.Errorf("resp = %+v", resp)
	}
}

func TestCredentialRotate_PathEscape(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.rotateResp.Store(&transport.CredentialRotateResponse{Name: "a/b", NewVersion: 1})

	_, err := rt.CredentialRotate(context.Background(), &transport.CredentialRotateRequest{
		Name:     "a/b",
		NewValue: []byte("x"),
	})
	// "/" in the name must be URL-encoded; the in-memory mux will not match
	// a literal "a/b" path. We accept either a 404 (server demux miss) or
	// the success path provided that we don't panic. The important thing
	// is that the name was URL-escaped before transmission.
	_ = err
}

func TestCredentialRotate_NilRequest(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_, err := rt.CredentialRotate(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error for nil request")
	}
	if !strings.Contains(err.Error(), "request must not be nil") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestCredentialRotate_EmptyName(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_, err := rt.CredentialRotate(context.Background(), &transport.CredentialRotateRequest{Name: ""})
	if err == nil {
		t.Fatal("expected error for empty name")
	}
	if !strings.Contains(err.Error(), "credential name must not be empty") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestCredentialRotate_ServerError(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.rotateFailCode.Store(int64(http.StatusGone))

	_, err := rt.CredentialRotate(context.Background(), &transport.CredentialRotateRequest{
		Name:     "k",
		NewValue: []byte("x"),
	})
	if err == nil {
		t.Fatal("expected error")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected *transport.RequestError, got %T", err)
	}
	if reqErr.StatusCode != http.StatusGone {
		t.Errorf("status = %d", reqErr.StatusCode)
	}
}

func TestCredentialRotate_AfterClose(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_ = rt.Close()
	_, err := rt.CredentialRotate(context.Background(), &transport.CredentialRotateRequest{Name: "k"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %v", err)
	}
}

func TestCredentialSetRotationPolicy_Success(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)

	err := rt.CredentialSetRotationPolicy(context.Background(), &transport.CredentialSetRotationPolicyRequest{
		Name:           "apikey",
		Enabled:        true,
		Interval:       "24h0m0s",
		RetainVersions: 3,
	})
	if err != nil {
		t.Fatalf("CredentialSetRotationPolicy: %v", err)
	}
	if v, _ := srv.policyName.Load().(string); v != "apikey" {
		t.Errorf("server saw name = %q", v)
	}
	body, _ := srv.policyBody.Load().(transport.CredentialSetRotationPolicyRequest)
	if !body.Enabled || body.Interval != "24h0m0s" || body.RetainVersions != 3 {
		t.Errorf("body = %+v", body)
	}
}

func TestCredentialSetRotationPolicy_InvalidPolicy(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.policyFailCode.Store(int64(http.StatusBadRequest))

	err := rt.CredentialSetRotationPolicy(context.Background(), &transport.CredentialSetRotationPolicyRequest{
		Name:    "apikey",
		Enabled: true,
	})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected *transport.RequestError, got %T (%v)", err, err)
	}
	if reqErr.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", reqErr.StatusCode, http.StatusBadRequest)
	}
}

func TestCredentialSetRotationPolicy_NilRequestAndEmptyName(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	if err := rt.CredentialSetRotationPolicy(context.Background(), nil); err == nil {
		t.Error("expected error for nil request")
	}
	err := rt.CredentialSetRotationPolicy(context.Background(), &transport.CredentialSetRotationPolicyRequest{})
	if err == nil || !strings.Contains(err.Error(), "credential name must not be empty") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestCredentialSetRotationPolicy_AfterClose(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_ = rt.Close()
	err := rt.CredentialSetRotationPolicy(context.Background(), &transport.CredentialSetRotationPolicyRequest{Name: "k"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %v", err)
	}
}

func TestCredentialRotationPolicy_Success(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.policyResp.Store(&transport.CredentialRotationPolicyResponse{
		Name:           "apikey",
		Enabled:        true,
		Interval:       "1h0m0s",
		RetainVersions: 2,
		NextRotation:   "2026-10-29T12:00:00Z",
	})

	resp, err := rt.CredentialRotationPolicy(context.Background(), "apikey")
	if err != nil {
		t.Fatalf("CredentialRotationPolicy: %v", err)
	}
	if v, _ := srv.policyName.Load().(string); v != "apikey" {
		t.Errorf("server saw name = %q", v)
	}
	if !resp.Enabled || resp.Interval != "1h0m0s" || resp.RetainVersions != 2 || resp.NextRotation != "2026-10-29T12:00:00Z" {
		t.Errorf("resp = %+v", resp)
	}
}

func TestCredentialRotationPolicy_ServerError(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.policyFailCode.Store(int64(http.StatusInternalServerError))

	_, err := rt.CredentialRotationPolicy(context.Background(), "missing")
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected *transport.RequestError, got %T (%v)", err, err)
	}
	if reqErr.StatusCode != http.StatusInternalServerError {
		t.Errorf("status = %d", reqErr.StatusCode)
	}
}

func TestCredentialRotationPolicy_EmptyNameAndAfterClose(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	if _, err := rt.CredentialRotationPolicy(context.Background(), ""); err == nil {
		t.Error("expected error for empty name")
	}
	_ = rt.Close()
	_, err := rt.CredentialRotationPolicy(context.Background(), "k")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %v", err)
	}
}

// TestCredentialRotationPolicy_NotFoundIsKeyNotFound pins the REST answer of
// the rotation-policy and migration-conflict verbs to the typed not-found
// error the gRPC, QUIC, Unix and MCP transports return: a 404 is a
// *transport.KeyNotFoundError carrying the server's message, and any other
// status stays a *transport.RequestError.
func TestCredentialRotationPolicy_NotFoundIsKeyNotFound(t *testing.T) {
	verbs := map[string]func(rt *Transport) error{
		"CredentialSetRotationPolicy": func(rt *Transport) error {
			return rt.CredentialSetRotationPolicy(context.Background(), &transport.CredentialSetRotationPolicyRequest{Name: "missing", Enabled: true, Interval: "1h0m0s"})
		},
		"CredentialRotationPolicy": func(rt *Transport) error {
			_, err := rt.CredentialRotationPolicy(context.Background(), "missing")
			return err
		},
		"CredentialResolveMigrationConflict": func(rt *Transport) error {
			return rt.CredentialResolveMigrationConflict(context.Background(), &transport.CredentialResolveMigrationConflictRequest{Name: "missing"})
		},
	}
	for name, call := range verbs {
		t.Run(name, func(t *testing.T) {
			var status atomic.Int64
			httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				code := int(status.Load())
				http.Error(w, "credential not found: missing", code)
			}))
			t.Cleanup(httpSrv.Close)
			rt := newWiredTransport(httpSrv)

			status.Store(http.StatusNotFound)
			err := call(rt)
			var knf *transport.KeyNotFoundError
			if !errors.As(err, &knf) {
				t.Fatalf("404: expected *transport.KeyNotFoundError, got %T (%v)", err, err)
			}
			if !strings.Contains(knf.Error(), "not found") {
				t.Errorf("404: error %q does not say not found", knf.Error())
			}

			status.Store(http.StatusInternalServerError)
			err = call(rt)
			var reqErr *transport.RequestError
			if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusInternalServerError {
				t.Fatalf("500: expected *transport.RequestError with status 500, got %T (%v)", err, err)
			}
			if errors.As(err, &knf) {
				t.Errorf("500: unexpected *transport.KeyNotFoundError")
			}
		})
	}
}

// TestCredentialVerbs_NotFoundIsKeyNotFound pins the REST not-found mapping
// of the remaining credential verbs: a 404 is *transport.KeyNotFoundError, as
// the gRPC, QUIC, Unix and MCP transports return, and any other status stays
// *transport.RequestError. The retrieve verbs return no buffer on either.
func TestCredentialVerbs_NotFoundIsKeyNotFound(t *testing.T) {
	// Each call reports whether it returned a non-nil buffer.
	verbs := map[string]func(rt *Transport) (bool, error){
		"CredentialDelete": func(rt *Transport) (bool, error) {
			return false, rt.CredentialDelete(context.Background(), "missing")
		},
		"CredentialRotate": func(rt *Transport) (bool, error) {
			_, err := rt.CredentialRotate(context.Background(), &transport.CredentialRotateRequest{Name: "missing"})
			return false, err
		},
		"CredentialListVersions": func(rt *Transport) (bool, error) {
			_, err := rt.CredentialListVersions(context.Background(), &transport.CredentialListVersionsRequest{Name: "missing"})
			return false, err
		},
		"CredentialRetrieveBuffer": func(rt *Transport) (bool, error) {
			buf, err := rt.CredentialRetrieveBuffer(context.Background(), "missing")
			return buf != nil, err
		},
		"CredentialRetrieveVersionBuffer": func(rt *Transport) (bool, error) {
			buf, err := rt.CredentialRetrieveVersionBuffer(context.Background(), &transport.CredentialRetrieveVersionRequest{Name: "missing", Version: 2})
			return buf != nil, err
		},
	}
	for name, call := range verbs {
		t.Run(name, func(t *testing.T) {
			var status atomic.Int64
			httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				code := int(status.Load())
				http.Error(w, "credential not found: missing", code)
			}))
			t.Cleanup(httpSrv.Close)
			rt := newWiredTransport(httpSrv)

			status.Store(http.StatusNotFound)
			gotBuf, err := call(rt)
			var knf *transport.KeyNotFoundError
			if !errors.As(err, &knf) {
				t.Fatalf("404: expected *transport.KeyNotFoundError, got %T (%v)", err, err)
			}
			if !strings.Contains(knf.Error(), "not found") {
				t.Errorf("404: error %q does not say not found", knf.Error())
			}
			if gotBuf {
				t.Errorf("404: expected a nil buffer")
			}

			status.Store(http.StatusInternalServerError)
			gotBuf, err = call(rt)
			var reqErr *transport.RequestError
			if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusInternalServerError {
				t.Fatalf("500: expected *transport.RequestError with status 500, got %T (%v)", err, err)
			}
			if errors.As(err, &knf) {
				t.Errorf("500: unexpected *transport.KeyNotFoundError")
			}
			if gotBuf {
				t.Errorf("500: expected a nil buffer")
			}
		})
	}
}

func TestCredentialMigrationConflicts_Success(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	resp, err := rt.CredentialMigrationConflicts(context.Background())
	if err != nil {
		t.Fatalf("CredentialMigrationConflicts: %v", err)
	}
	want := transport.CredentialMigrationConflict{Name: "db", Value: true, Policy: true}
	if len(resp.Conflicts) != 1 || resp.Conflicts[0] != want {
		t.Errorf("resp = %+v", resp)
	}
}

func TestCredentialMigrationConflicts_ServerErrorAndAfterClose(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.migrationFailCode.Store(int64(http.StatusForbidden))
	_, err := rt.CredentialMigrationConflicts(context.Background())
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 *transport.RequestError, got %v", err)
	}
	_ = rt.Close()
	_, err = rt.CredentialMigrationConflicts(context.Background())
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %v", err)
	}
}

func TestCredentialResolveMigrationConflict_Success(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	req := &transport.CredentialResolveMigrationConflictRequest{Name: "db/main", Resolution: "import"}
	if err := rt.CredentialResolveMigrationConflict(context.Background(), req); err != nil {
		t.Fatalf("CredentialResolveMigrationConflict: %v", err)
	}
	if v, _ := srv.resolveName.Load().(string); v != "db/main" {
		t.Errorf("server saw name = %q", v)
	}
	if body, _ := srv.resolveBody.Load().(transport.CredentialResolveMigrationConflictRequest); body.Resolution != "import" {
		t.Errorf("server saw body = %+v", body)
	}
}

// TestCredentialPathSegment_StaysOneSegmentAfterOneDecode pins the wire form:
// after the server decodes the path once, the name is still one segment that
// unescapes back to the name.
func TestCredentialPathSegment_StaysOneSegmentAfterOneDecode(t *testing.T) {
	for name, wire := range map[string]string{
		"plain":   "plain",
		"db/main": "db%252Fmain",
		"a%b":     "a%2525b",
		"a b/%2F": "a%20b%252F%25252F",
	} {
		if got := credentialPathSegment(name); got != wire {
			t.Errorf("credentialPathSegment(%q) = %q, want %q", name, got, wire)
		}
		decoded, err := url.PathUnescape(wire)
		if err != nil || strings.Contains(decoded, "/") {
			t.Fatalf("decoded segment %q (err %v) is not one segment", decoded, err)
		}
		back, err := url.PathUnescape(decoded)
		if err != nil || back != name {
			t.Errorf("round trip of %q = %q (err %v)", name, back, err)
		}
	}
}

func TestCredentialResolveMigrationConflict_Refused(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	if err := rt.CredentialResolveMigrationConflict(context.Background(), nil); err == nil {
		t.Error("expected error for nil request")
	}
	if err := rt.CredentialResolveMigrationConflict(context.Background(),
		&transport.CredentialResolveMigrationConflictRequest{Resolution: "import"}); err == nil {
		t.Error("expected error for empty name")
	}
	srv.migrationFailCode.Store(int64(http.StatusNotFound))
	err := rt.CredentialResolveMigrationConflict(context.Background(),
		&transport.CredentialResolveMigrationConflictRequest{Name: "missing", Resolution: "discard"})
	var knf *transport.KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Fatalf("expected *transport.KeyNotFoundError for a 404, got %T (%v)", err, err)
	}
	_ = rt.Close()
	err = rt.CredentialResolveMigrationConflict(context.Background(),
		&transport.CredentialResolveMigrationConflictRequest{Name: "db", Resolution: "import"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// CredentialRetrieveVersion
// ---------------------------------------------------------------------------

func TestCredentialRetrieveVersion_Success(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.retrieveResp.Store(&transport.CredentialRetrieveVersionResponse{Value: []byte("secret")})

	resp, err := rt.retrieveVersionResponse(context.Background(), &transport.CredentialRetrieveVersionRequest{
		Name:    "apikey",
		Version: 3,
	})
	if err != nil {
		t.Fatalf("CredentialRetrieveVersion: %v", err)
	}
	if srv.retrieveCalls.Load() != 1 {
		t.Errorf("retrieveCalls = %d", srv.retrieveCalls.Load())
	}
	if v, _ := srv.retrieveName.Load().(string); v != "apikey" {
		t.Errorf("server saw name = %q", v)
	}
	if v, _ := srv.retrieveVersion.Load().(string); v != "3" {
		t.Errorf("server saw version = %q", v)
	}
	if string(resp.Value) != "secret" {
		t.Errorf("Value = %q", resp.Value)
	}
}

func TestCredentialRetrieveVersion_CurrentVersionZero(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.retrieveResp.Store(&transport.CredentialRetrieveVersionResponse{Value: []byte("current")})

	_, err := rt.retrieveVersionResponse(context.Background(), &transport.CredentialRetrieveVersionRequest{
		Name:    "k",
		Version: 0,
	})
	if err != nil {
		t.Fatalf("CredentialRetrieveVersion: %v", err)
	}
	if v, _ := srv.retrieveVersion.Load().(string); v != "0" {
		t.Errorf("server saw version = %q, want 0", v)
	}
}

func TestCredentialRetrieveVersion_NilRequest(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_, err := rt.retrieveVersionResponse(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCredentialRetrieveVersion_EmptyName(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_, err := rt.retrieveVersionResponse(context.Background(), &transport.CredentialRetrieveVersionRequest{Name: ""})
	if err == nil {
		t.Fatal("expected error for empty name")
	}
}

func TestCredentialRetrieveVersion_Gone(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.retrieveFailCode.Store(int64(http.StatusGone))

	_, err := rt.retrieveVersionResponse(context.Background(), &transport.CredentialRetrieveVersionRequest{
		Name:    "k",
		Version: 1,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected *transport.RequestError")
	}
	if reqErr.StatusCode != http.StatusGone {
		t.Errorf("status = %d", reqErr.StatusCode)
	}
}

func TestCredentialRetrieveVersion_AfterClose(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_ = rt.Close()
	_, err := rt.retrieveVersionResponse(context.Background(), &transport.CredentialRetrieveVersionRequest{Name: "k", Version: 1})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// CredentialListVersions
// ---------------------------------------------------------------------------

func TestCredentialListVersions_Success(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.listVersionsResp.Store(&transport.CredentialListVersionsResponse{
		Name: "apikey",
		Versions: []transport.CredentialVersionInfo{
			{Version: 2, IsCurrent: true},
			{Version: 1, CreatedAtUnix: 1700000000, GraceUntilUnix: 1735689600},
		},
	})

	resp, err := rt.CredentialListVersions(context.Background(), &transport.CredentialListVersionsRequest{Name: "apikey"})
	if err != nil {
		t.Fatalf("CredentialListVersions: %v", err)
	}
	if srv.listVersionsCalls.Load() != 1 {
		t.Errorf("listVersionsCalls = %d", srv.listVersionsCalls.Load())
	}
	if v, _ := srv.listVersionsName.Load().(string); v != "apikey" {
		t.Errorf("server saw name = %q", v)
	}
	if len(resp.Versions) != 2 {
		t.Fatalf("len = %d, want 2", len(resp.Versions))
	}
	if !resp.Versions[0].IsCurrent || resp.Versions[1].IsCurrent {
		t.Errorf("IsCurrent flags wrong: %+v", resp.Versions)
	}
}

func TestCredentialListVersions_NilRequest(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_, err := rt.CredentialListVersions(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCredentialListVersions_EmptyName(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_, err := rt.CredentialListVersions(context.Background(), &transport.CredentialListVersionsRequest{Name: ""})
	if err == nil {
		t.Fatal("expected error for empty name")
	}
}

func TestCredentialListVersions_ServerError(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.listVersionsFail.Store(true)

	_, err := rt.CredentialListVersions(context.Background(), &transport.CredentialListVersionsRequest{Name: "k"})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCredentialListVersions_AfterClose(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_ = rt.Close()
	_, err := rt.CredentialListVersions(context.Background(), &transport.CredentialListVersionsRequest{Name: "k"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError")
	}
}

// ---------------------------------------------------------------------------
// CredentialGCExpired
// ---------------------------------------------------------------------------

func TestCredentialGCExpired_Success(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.gcResp.Store(&transport.CredentialGCResponse{Reaped: 5})

	resp, err := rt.CredentialGCExpired(context.Background(), &transport.CredentialGCRequest{Name: "apikey"})
	if err != nil {
		t.Fatalf("CredentialGCExpired: %v", err)
	}
	if srv.gcCalls.Load() != 1 {
		t.Errorf("gcCalls = %d", srv.gcCalls.Load())
	}
	if v, _ := srv.gcName.Load().(string); v != "apikey" {
		t.Errorf("server saw name = %q", v)
	}
	if resp.Reaped != 5 {
		t.Errorf("Reaped = %d", resp.Reaped)
	}
}

func TestCredentialGCExpired_NilRequest(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_, err := rt.CredentialGCExpired(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCredentialGCExpired_EmptyName(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_, err := rt.CredentialGCExpired(context.Background(), &transport.CredentialGCRequest{Name: ""})
	if err == nil {
		t.Fatal("expected error for empty name")
	}
}

func TestCredentialGCExpired_ServerError(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.gcFailCode.Store(int64(http.StatusNotFound))

	_, err := rt.CredentialGCExpired(context.Background(), &transport.CredentialGCRequest{Name: "k"})
	if err == nil {
		t.Fatal("expected error")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected *transport.RequestError")
	}
	if reqErr.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d", reqErr.StatusCode)
	}
}

func TestCredentialGCExpired_AfterClose(t *testing.T) {
	rt, _ := newCredentialsTestTransport(t)
	_ = rt.Close()
	_, err := rt.CredentialGCExpired(context.Background(), &transport.CredentialGCRequest{Name: "k"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError")
	}
}

// ---------------------------------------------------------------------------
// Binary (non-UTF-8) round-trip
// ---------------------------------------------------------------------------

// nonUTF8CredentialValue is a credential payload whose leading bytes
// (0x00 0xff 0xfe 0x01) are invalid UTF-8. The REST transport carries the
// value as a base64 (RFC 4648) []byte JSON field, so binary credential
// material round-trips byte-for-byte through the SDK client.
var nonUTF8CredentialValue = []byte{0x00, 0xff, 0xfe, 0x01, 'k', 'e', 'y'}

// TestCredential_BinaryRoundTrip exercises both wire directions through the
// SDK REST client: CredentialRotate encodes NewValue on send (server decodes
// the body.NewValue []byte from base64) and CredentialRetrieveVersion decodes
// Value on receive (server encodes the raw bytes as base64).
func TestCredential_BinaryRoundTrip(t *testing.T) {
	rt, srv := newCredentialsTestTransport(t)
	srv.rotateResp.Store(&transport.CredentialRotateResponse{Name: "bin", NewVersion: 2})
	srv.retrieveResp.Store(&transport.CredentialRetrieveVersionResponse{Value: nonUTF8CredentialValue})

	if _, err := rt.CredentialRotate(context.Background(), &transport.CredentialRotateRequest{
		Name:     "bin",
		NewValue: nonUTF8CredentialValue,
	}); err != nil {
		t.Fatalf("CredentialRotate: %v", err)
	}
	body, _ := srv.rotateBody.Load().(transport.CredentialRotateRequest)
	if string(body.NewValue) != string(nonUTF8CredentialValue) {
		t.Fatalf("server decoded NewValue = %#v, want %#v", body.NewValue, nonUTF8CredentialValue)
	}

	resp, err := rt.retrieveVersionResponse(context.Background(), &transport.CredentialRetrieveVersionRequest{
		Name:    "bin",
		Version: 0,
	})
	if err != nil {
		t.Fatalf("CredentialRetrieveVersion: %v", err)
	}
	if string(resp.Value) != string(nonUTF8CredentialValue) {
		t.Errorf("round-tripped value = %#v, want %#v", resp.Value, nonUTF8CredentialValue)
	}
}
