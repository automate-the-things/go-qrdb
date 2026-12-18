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

//go:build !integration

package rest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// These tests embed coverageCredentialService (rest_coverage_test.go,
// !integration), so they share its build tag.

// lifecycleCredentialService is a credential service that serves the
// lifecycle verbs and records what each was asked.
type lifecycleCredentialService struct {
	*coverageCredentialService
	err      error
	calls    []string
	name     string
	versions []uint64
	md       map[string]string
	info     *credentials.CredentialInfo
}

func (l *lifecycleCredentialService) CredentialSoftDelete(_ context.Context, name string) error {
	l.calls, l.name = append(l.calls, "soft-delete"), name
	return l.err
}

func (l *lifecycleCredentialService) CredentialUndelete(_ context.Context, name string) error {
	l.calls, l.name = append(l.calls, "undelete"), name
	return l.err
}

func (l *lifecycleCredentialService) CredentialDestroyVersions(_ context.Context, name string, versions ...uint64) error {
	l.calls, l.name, l.versions = append(l.calls, "destroy"), name, versions
	return l.err
}

func (l *lifecycleCredentialService) CredentialSetMetadata(_ context.Context, name string, md map[string]string) error {
	l.calls, l.name, l.md = append(l.calls, "metadata"), name, md
	return l.err
}

func (l *lifecycleCredentialService) CredentialDescribe(_ context.Context, name string) (*credentials.CredentialInfo, error) {
	l.calls, l.name = append(l.calls, "describe"), name
	if l.err != nil {
		return nil, l.err
	}
	return l.info, nil
}

func newLifecycleServer(l *lifecycleCredentialService) *Server {
	return NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithCredentialService(l))
}

func serveLifecycle(s *Server, method, path, body string) *httptest.ResponseRecorder {
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, path, nil)
	} else {
		req = httptest.NewRequest(method, path, strings.NewReader(body))
	}
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	return rec
}

func TestCredentialLifecycleREST_SoftDeleteAndUndelete(t *testing.T) {
	l := &lifecycleCredentialService{coverageCredentialService: newCoverageCredentialService()}
	s := newLifecycleServer(l)
	for _, op := range []string{"soft-delete", "undelete"} {
		rec := serveLifecycle(s, http.MethodPost, "/v1/credentials/db-pass/"+op, "")
		assertStatus(t, rec, http.StatusNoContent)
		if l.name != "db-pass" {
			t.Fatalf("%s: name = %q, want db-pass", op, l.name)
		}
	}
	if strings.Join(l.calls, ",") != "soft-delete,undelete" {
		t.Fatalf("calls = %v", l.calls)
	}
}

func TestCredentialLifecycleREST_DestroyDecodesVersions(t *testing.T) {
	l := &lifecycleCredentialService{coverageCredentialService: newCoverageCredentialService()}
	s := newLifecycleServer(l)
	rec := serveLifecycle(s, http.MethodPost, "/v1/credentials/k/destroy", `{"versions":[1,3]}`)
	assertStatus(t, rec, http.StatusNoContent)
	if len(l.versions) != 2 || l.versions[0] != 1 || l.versions[1] != 3 {
		t.Fatalf("versions = %v, want [1 3]", l.versions)
	}

	// An empty body destroys every retained version.
	rec = serveLifecycle(s, http.MethodPost, "/v1/credentials/k/destroy", "")
	assertStatus(t, rec, http.StatusNoContent)
	if len(l.versions) != 0 {
		t.Fatalf("versions = %v, want none", l.versions)
	}
}

func TestCredentialLifecycleREST_MetadataDecodesMap(t *testing.T) {
	l := &lifecycleCredentialService{coverageCredentialService: newCoverageCredentialService()}
	s := newLifecycleServer(l)
	rec := serveLifecycle(s, http.MethodPut, "/v1/credentials/k/metadata", `{"metadata":{"owner":"ops"}}`)
	assertStatus(t, rec, http.StatusNoContent)
	if l.md["owner"] != "ops" || len(l.md) != 1 {
		t.Fatalf("metadata = %v", l.md)
	}
}

func TestCredentialLifecycleREST_MalformedBodyIs400(t *testing.T) {
	for _, op := range []struct{ method, op string }{
		{http.MethodPost, "destroy"},
		{http.MethodPut, "metadata"},
	} {
		l := &lifecycleCredentialService{coverageCredentialService: newCoverageCredentialService()}
		rec := serveLifecycle(newLifecycleServer(l), op.method, "/v1/credentials/k/"+op.op, "{not json")
		assertStatus(t, rec, http.StatusBadRequest)
		if len(l.calls) != 0 {
			t.Fatalf("%s: service called on a malformed body: %v", op.op, l.calls)
		}
	}
}

// TestCredentialLifecycleREST_MisspelledSelectorIs400 verifies a body whose
// field the request does not name, or with input after its JSON value, is
// refused before the service is called: a misspelled destroy selector must
// not decode to an empty one, which destroys every version.
func TestCredentialLifecycleREST_MisspelledSelectorIs400(t *testing.T) {
	for _, tc := range []struct{ method, op, body string }{
		{http.MethodPost, "destroy", `{"version":[2]}`},
		{http.MethodPost, "destroy", `{"Versions":[2],"version":1}`},
		{http.MethodPost, "destroy", `{"versions":[2]} {"versions":[]}`},
		{http.MethodPost, "destroy", `{"versions":[2]}x`},
		{http.MethodPut, "metadata", `{"meta":{"owner":"ops"}}`},
		{http.MethodPut, "metadata", `{"metadata":{}} []`},
	} {
		l := &lifecycleCredentialService{coverageCredentialService: newCoverageCredentialService()}
		rec := serveLifecycle(newLifecycleServer(l), tc.method, "/v1/credentials/k/"+tc.op, tc.body)
		assertStatus(t, rec, http.StatusBadRequest)
		if len(l.calls) != 0 {
			t.Fatalf("%s %s: service called: %v", tc.op, tc.body, l.calls)
		}
	}
}

// TestCredentialLifecycleREST_MisspelledSelectorKeepsEveryVersion drives the
// destroy route over a real credential service: the misspelled selector is
// refused and every version stays readable.
func TestCredentialLifecycleREST_MisspelledSelectorKeepsEveryVersion(t *testing.T) {
	ctx := context.Background()
	svc := newLifecycleRealService(t)
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour}); err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithCredentialService(service.NewCredentialService(svc)))
	rec := serveLifecycle(s, http.MethodPost, "/v1/credentials/k/destroy", `{"version":[2]}`)
	assertStatus(t, rec, http.StatusBadRequest)
	for v, want := range map[uint64]string{1: "v1", 2: "v2"} {
		buf, err := svc.RetrieveCredentialVersionBuffer(ctx, "k", v)
		if err != nil {
			t.Fatalf("version %d after a refused destroy: %v", v, err)
		}
		ok, err := buf.EqualBytes([]byte(want))
		buf.Destroy()
		if err != nil || !ok {
			t.Fatalf("version %d is not %q (err %v)", v, want, err)
		}
	}
}

// newLifecycleRealService is a barrier-strategy credential service over an
// in-memory guarded store.
func newLifecycleRealService(t *testing.T) *credentials.CredentialService {
	t.Helper()
	st, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	if err != nil {
		t.Fatalf("NewKVStore: %v", err)
	}
	svc, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, st, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	return svc
}

func TestCredentialLifecycleREST_WrongMethodIs405(t *testing.T) {
	l := &lifecycleCredentialService{coverageCredentialService: newCoverageCredentialService()}
	s := newLifecycleServer(l)
	rec := serveLifecycle(s, http.MethodGet, "/v1/credentials/k/soft-delete", "")
	assertStatus(t, rec, http.StatusMethodNotAllowed)
	if got := rec.Header().Get("Allow"); got != http.MethodPost {
		t.Fatalf("Allow = %q, want POST", got)
	}
	rec = serveLifecycle(s, http.MethodPost, "/v1/credentials/k/metadata", "")
	assertStatus(t, rec, http.StatusMethodNotAllowed)
	if got := rec.Header().Get("Allow"); got != http.MethodPut {
		t.Fatalf("Allow = %q, want PUT", got)
	}
	if len(l.calls) != 0 {
		t.Fatalf("service called on a wrong method: %v", l.calls)
	}
}

func TestCredentialLifecycleREST_DescribeEncodesState(t *testing.T) {
	deleted := time.Date(2026, 12, 1, 10, 0, 0, 0, time.FixedZone("x", 3600))
	l := &lifecycleCredentialService{
		coverageCredentialService: newCoverageCredentialService(),
		info: &credentials.CredentialInfo{
			Name:           "k",
			CurrentVersion: 4,
			DeletedAt:      deleted,
			Destroyed:      []uint64{1, 2},
			Metadata:       map[string]string{"owner": "ops"},
		},
	}
	rec := serveLifecycle(newLifecycleServer(l), http.MethodGet, "/v1/credentials/k/describe", "")
	assertStatus(t, rec, http.StatusOK)
	var resp transport.CredentialDescribeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Name != "k" || resp.CurrentVersion != 4 || len(resp.Destroyed) != 2 || resp.Metadata["owner"] != "ops" {
		t.Fatalf("resp = %+v", resp)
	}
	if resp.DeletedAt == nil || !resp.DeletedAt.Equal(deleted) || resp.DeletedAt.Location() != time.UTC {
		t.Fatalf("DeletedAt = %v, want %v in UTC", resp.DeletedAt, deleted)
	}

	// A live credential carries no deleted_at.
	l.info.DeletedAt = time.Time{}
	rec = serveLifecycle(newLifecycleServer(l), http.MethodGet, "/v1/credentials/k/describe", "")
	assertStatus(t, rec, http.StatusOK)
	resp = transport.CredentialDescribeResponse{}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.DeletedAt != nil {
		t.Fatalf("DeletedAt = %v, want nil", resp.DeletedAt)
	}
}

func TestCredentialLifecycleREST_ServiceErrorsAreClassified(t *testing.T) {
	cases := []struct {
		err  error
		want int
	}{
		{credentials.ErrCredentialNotFound, http.StatusNotFound},
		{credentials.ErrCredentialDeleted, http.StatusConflict},
		{credentials.ErrInvalidMetadata, http.StatusBadRequest},
	}
	for _, c := range cases {
		for op, method := range credentialLifecycleOps {
			l := &lifecycleCredentialService{coverageCredentialService: newCoverageCredentialService(), err: c.err}
			rec := serveLifecycle(newLifecycleServer(l), method, "/v1/credentials/k/"+op, "")
			if rec.Code != c.want {
				t.Fatalf("%s with %v: status = %d, want %d", op, c.err, rec.Code, c.want)
			}
		}
	}
}
