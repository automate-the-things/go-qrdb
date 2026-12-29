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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// nonUTF8CredentialValue is a credential payload with bytes that are invalid
// UTF-8 (leading 0x00 0xff 0xfe 0x01). Credentials routinely carry such
// non-UTF-8 content (private keys, certificates, random tokens); these tests
// prove it round-trips byte-for-byte over the JSON REST transport, which
// carries the value as a base64 (RFC 4648) []byte field.
var nonUTF8CredentialValue = []byte{0x00, 0xff, 0xfe, 0x01, 'k', 'e', 'y'}

// ---------------------------------------------------------------------------
// CredentialList
// ---------------------------------------------------------------------------

func TestHandleCredentialList_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialList(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialList_Success(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.listFn = func(_ context.Context) ([]string, error) {
		return []string{"alpha", "beta"}, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialList(rec, req)
	assertStatus(t, rec, http.StatusOK)

	var resp transport.CredentialListResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Names) != 2 || resp.Names[0] != "alpha" || resp.Names[1] != "beta" {
		t.Errorf("names = %v, want [alpha beta]", resp.Names)
	}
}

func TestHandleCredentialList_EmptyNamesEncodedAsArray(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.listFn = func(_ context.Context) ([]string, error) {
		return nil, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialList(rec, req)
	assertStatus(t, rec, http.StatusOK)
	if !strings.Contains(rec.Body.String(), `"names":[]`) {
		t.Errorf("expected names:[] in body, got %s", rec.Body.String())
	}
}

func TestHandleCredentialList_EnumerationNotSupported(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.listFn = func(_ context.Context) ([]string, error) {
		return nil, credentials.ErrEnumerationNotSupported
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialList(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

// TestHandleCredentialList_NoDedicatedBarrier proves a tenant without a
// dedicated barrier is answered 409, a state of the tenant, not 501, a
// missing node capability (go-qrdb#2081): the web UI's admin-view probe
// lists credentials on connect and must not see a 5xx.
func TestHandleCredentialList_NoDedicatedBarrier(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.listFn = func(_ context.Context) ([]string, error) {
		return nil, &service.NoTenantCredentialStoreError{TenantID: "t"}
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialList(rec, req)
	assertStatus(t, rec, http.StatusConflict)
}

// ---------------------------------------------------------------------------
// CredentialRotate
// ---------------------------------------------------------------------------

func TestHandleCredentialRotate_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/rotate", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	s.handleCredentialRotate(rec, req, "k")
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialRotate_EmptyName(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials//rotate", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	s.handleCredentialRotate(rec, req, "")
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialRotate_BadBody(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/rotate", strings.NewReader(`not-json`))
	rec := httptest.NewRecorder()
	s.handleCredentialRotate(rec, req, "k")
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialRotate_Success(t *testing.T) {
	graceUntil := time.Unix(1735689600, 0).UTC() // 2025-01-01T00:00:00Z
	svc := newCoverageCredentialService()
	svc.rotateFn = func(_ context.Context, name string, opts credentials.RotateOptions) (*credentials.RotateResult, error) {
		if name != "apikey" {
			t.Errorf("name = %q, want apikey", name)
		}
		if string(opts.NewValue) != "newsecret" {
			t.Errorf("NewValue = %q, want newsecret", string(opts.NewValue))
		}
		if opts.GracePeriod != 60*time.Second {
			t.Errorf("GracePeriod = %v, want 60s", opts.GracePeriod)
		}
		return &credentials.RotateResult{
			Name:            name,
			PreviousVersion: 1,
			NewVersion:      2,
			GraceUntil:      graceUntil,
		}, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))

	body := `{"name":"ignored","new_value":"bmV3c2VjcmV0","grace_period_seconds":60}`
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/apikey/rotate", strings.NewReader(body))
	rec := httptest.NewRecorder()
	s.handleCredentialRotate(rec, req, "apikey")
	assertStatus(t, rec, http.StatusOK)

	var resp transport.CredentialRotateResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Name != "apikey" {
		t.Errorf("Name = %q, want apikey", resp.Name)
	}
	if resp.PreviousVersion != 1 || resp.NewVersion != 2 {
		t.Errorf("versions = %d/%d, want 1/2", resp.PreviousVersion, resp.NewVersion)
	}
	if resp.GraceUntilUnix != graceUntil.Unix() {
		t.Errorf("GraceUntilUnix = %d, want %d", resp.GraceUntilUnix, graceUntil.Unix())
	}
}

func TestHandleCredentialRotate_NoGrace(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.rotateFn = func(_ context.Context, name string, opts credentials.RotateOptions) (*credentials.RotateResult, error) {
		if opts.GracePeriod != 0 {
			t.Errorf("GracePeriod = %v, want 0", opts.GracePeriod)
		}
		return &credentials.RotateResult{
			Name:            name,
			PreviousVersion: 0,
			NewVersion:      1,
		}, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))

	body := `{"new_value":"eA=="}`
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/rotate", strings.NewReader(body))
	rec := httptest.NewRecorder()
	s.handleCredentialRotate(rec, req, "k")
	assertStatus(t, rec, http.StatusOK)

	var resp transport.CredentialRotateResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.GraceUntilUnix != 0 {
		t.Errorf("GraceUntilUnix = %d, want 0 (omitted)", resp.GraceUntilUnix)
	}
}

func TestHandleCredentialRotate_InvalidGracePeriod(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.rotateFn = func(_ context.Context, _ string, _ credentials.RotateOptions) (*credentials.RotateResult, error) {
		return nil, credentials.ErrInvalidGracePeriod
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/rotate", strings.NewReader(`{"new_value":"eA=="}`))
	rec := httptest.NewRecorder()
	s.handleCredentialRotate(rec, req, "k")
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialRotate_EmptyValue(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.rotateFn = func(_ context.Context, _ string, _ credentials.RotateOptions) (*credentials.RotateResult, error) {
		return nil, credentials.ErrEmptyCredentialValue
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/rotate", strings.NewReader(`{"new_value":""}`))
	rec := httptest.NewRecorder()
	s.handleCredentialRotate(rec, req, "k")
	assertStatus(t, rec, http.StatusBadRequest)
}

// ---------------------------------------------------------------------------
// CredentialRetrieveVersion
// ---------------------------------------------------------------------------

func TestHandleCredentialRetrieveVersion_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/0", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialRetrieveVersion(rec, req, "k", "0")
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialRetrieveVersion_InvalidVersion(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/abc", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialRetrieveVersion(rec, req, "k", "abc")
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialRetrieveVersion_EmptyName(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials//versions/0", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialRetrieveVersion(rec, req, "", "0")
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialRetrieveVersion_Success(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.retrieveVersionFn = func(_ context.Context, name string, version uint64) ([]byte, error) {
		if name != "k" || version != 3 {
			t.Errorf("got name=%q version=%d, want k/3", name, version)
		}
		return []byte("hello"), nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/3", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialRetrieveVersion(rec, req, "k", "3")
	assertStatus(t, rec, http.StatusOK)

	var resp transport.CredentialRetrieveVersionResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if string(resp.Value) != "hello" {
		t.Errorf("Value = %q, want hello", resp.Value)
	}
}

func TestHandleCredentialRetrieveVersion_VersionExpired(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.retrieveVersionFn = func(_ context.Context, _ string, _ uint64) ([]byte, error) {
		return nil, credentials.ErrVersionExpired
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/1", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialRetrieveVersion(rec, req, "k", "1")
	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleCredentialRetrieveVersion_VersionNotFound(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.retrieveVersionFn = func(_ context.Context, _ string, _ uint64) ([]byte, error) {
		return nil, credentials.ErrVersionNotFound
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/99", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialRetrieveVersion(rec, req, "k", "99")
	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleCredentialRetrieveVersion_CredentialNotFound(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.retrieveVersionFn = func(_ context.Context, _ string, _ uint64) ([]byte, error) {
		return nil, credentials.ErrCredentialNotFound
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/0", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialRetrieveVersion(rec, req, "k", "0")
	assertStatus(t, rec, http.StatusNotFound)
}

// ---------------------------------------------------------------------------
// CredentialListVersions
// ---------------------------------------------------------------------------

func TestHandleCredentialListVersions_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialListVersions(rec, req, "k")
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialListVersions_EmptyName(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials//versions", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialListVersions(rec, req, "")
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialListVersions_Success(t *testing.T) {
	created := time.Unix(1700000000, 0).UTC()
	grace := time.Unix(1735689600, 0).UTC()
	svc := newCoverageCredentialService()
	svc.listVersionsFn = func(_ context.Context, name string) ([]credentials.CredentialVersion, error) {
		return []credentials.CredentialVersion{
			{Name: name, Version: 2, IsCurrent: true},
			{Name: name, Version: 1, CreatedAt: created, GraceUntil: grace},
		}, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialListVersions(rec, req, "k")
	assertStatus(t, rec, http.StatusOK)

	var resp transport.CredentialListVersionsResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Name != "k" {
		t.Errorf("Name = %q, want k", resp.Name)
	}
	if len(resp.Versions) != 2 {
		t.Fatalf("len = %d, want 2", len(resp.Versions))
	}
	if resp.Versions[0].Version != 2 || !resp.Versions[0].IsCurrent {
		t.Errorf("current = %+v", resp.Versions[0])
	}
	if resp.Versions[1].Version != 1 || resp.Versions[1].IsCurrent {
		t.Errorf("historical = %+v", resp.Versions[1])
	}
	if resp.Versions[1].CreatedAtUnix != created.Unix() {
		t.Errorf("CreatedAtUnix = %d, want %d", resp.Versions[1].CreatedAtUnix, created.Unix())
	}
	if resp.Versions[1].GraceUntilUnix != grace.Unix() {
		t.Errorf("GraceUntilUnix = %d, want %d", resp.Versions[1].GraceUntilUnix, grace.Unix())
	}
}

func TestHandleCredentialListVersions_NotFound(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.listVersionsFn = func(_ context.Context, _ string) ([]credentials.CredentialVersion, error) {
		return nil, credentials.ErrCredentialNotFound
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialListVersions(rec, req, "k")
	assertStatus(t, rec, http.StatusNotFound)
}

// ---------------------------------------------------------------------------
// CredentialGCExpired
// ---------------------------------------------------------------------------

func TestHandleCredentialGCExpired_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/gc", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialGCExpired(rec, req, "k")
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialGCExpired_EmptyName(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials//gc", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialGCExpired(rec, req, "")
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialGCExpired_Success(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.gcFn = func(_ context.Context, name string) (int, error) {
		if name != "k" {
			t.Errorf("name = %q, want k", name)
		}
		return 7, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/gc", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialGCExpired(rec, req, "k")
	assertStatus(t, rec, http.StatusOK)

	var resp transport.CredentialGCResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Reaped != 7 {
		t.Errorf("Reaped = %d, want 7", resp.Reaped)
	}
}

func TestHandleCredentialGCExpired_ServiceError(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.gcFn = func(_ context.Context, _ string) (int, error) {
		return 0, credentials.ErrCredentialNotFound
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/gc", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialGCExpired(rec, req, "k")
	assertStatus(t, rec, http.StatusNotFound)
}

// ---------------------------------------------------------------------------
// handleCredentialByPath dispatcher
// ---------------------------------------------------------------------------

func TestHandleCredentialByPath_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodDelete, "/v1/credentials/k", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialByPath_EmptyName(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodDelete, "/v1/credentials/", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialByPath_DispatchDelete(t *testing.T) {
	svc := newCoverageCredentialService()
	called := false
	svc.deleteFn = func(_ context.Context, name string) error {
		called = true
		if name != "k" {
			t.Errorf("name = %q, want k", name)
		}
		return nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodDelete, "/v1/credentials/k", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusNoContent)
	if !called {
		t.Error("deleteFn not invoked")
	}
}

func TestHandleCredentialByPath_DispatchRotate(t *testing.T) {
	svc := newCoverageCredentialService()
	called := false
	svc.rotateFn = func(_ context.Context, name string, _ credentials.RotateOptions) (*credentials.RotateResult, error) {
		called = true
		return &credentials.RotateResult{Name: name, PreviousVersion: 0, NewVersion: 1}, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/rotate", strings.NewReader(`{"new_value":"dg=="}`))
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusOK)
	if !called {
		t.Error("rotateFn not invoked")
	}
}

func TestHandleCredentialByPath_SetRotationPolicy(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPut, "/v1/credentials/k/rotation-policy",
		strings.NewReader(`{"enabled":true,"interval":"720h","retain_versions":2}`))
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusNoContent)
	want := credentials.RotationPolicy{Enabled: true, Interval: 720 * time.Hour, RetainVersions: 2}
	if svc.setPolicy != want {
		t.Fatalf("policy = %+v, want %+v", svc.setPolicy, want)
	}
}

func TestHandleCredentialByPath_SetRotationPolicyRefused(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	for name, body := range map[string]string{
		"bad interval": `{"enabled":true,"interval":"monthly","retain_versions":1}`,
		"bad retain":   `{"enabled":true,"interval":"1h","retain_versions":0}`,
		"bad body":     `{`,
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/v1/credentials/k/rotation-policy", strings.NewReader(body))
			rec := httptest.NewRecorder()
			s.handleCredentialByPath(rec, req)
			assertStatus(t, rec, http.StatusBadRequest)
		})
	}
	req := httptest.NewRequest(http.MethodPut, "/v1/credentials/missing/rotation-policy",
		strings.NewReader(`{"enabled":false}`))
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleCredentialByPath_RotationPolicy(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/rotation-policy", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusOK)
	var got transport.CredentialRotationPolicyResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := transport.CredentialRotationPolicyResponse{Name: "k", Enabled: true, Interval: "1h0m0s", RetainVersions: 2}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/credentials/missing/rotation-policy", nil)
	rec = httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusNotFound)

	req = httptest.NewRequest(http.MethodPost, "/v1/credentials/k/rotation-policy", nil)
	rec = httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusMethodNotAllowed)
}

func TestHandleCredentialRotationPolicy_NilServiceAndEmptyName(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	rec := httptest.NewRecorder()
	s.handleCredentialSetRotationPolicy(rec, httptest.NewRequest(http.MethodPut, "/", nil), "k")
	assertStatus(t, rec, http.StatusNotImplemented)
	rec = httptest.NewRecorder()
	s.handleCredentialRotationPolicy(rec, httptest.NewRequest(http.MethodGet, "/", nil), "k")
	assertStatus(t, rec, http.StatusNotImplemented)

	s = NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(newCoverageCredentialService()))
	rec = httptest.NewRecorder()
	s.handleCredentialSetRotationPolicy(rec, httptest.NewRequest(http.MethodPut, "/", nil), "")
	assertStatus(t, rec, http.StatusBadRequest)
	rec = httptest.NewRecorder()
	s.handleCredentialRotationPolicy(rec, httptest.NewRequest(http.MethodGet, "/", nil), "")
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialMigrationConflicts_Lists(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(newCoverageCredentialService()))
	rec := httptest.NewRecorder()
	s.handleCredentialMigrationConflicts(rec, httptest.NewRequest(http.MethodGet, "/v1/credentials/migration-conflicts", nil))
	assertStatus(t, rec, http.StatusOK)
	var got transport.CredentialMigrationConflictsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := []transport.CredentialMigrationConflict{{Name: "db", Value: true, Policy: true}}
	if len(got.Conflicts) != 1 || got.Conflicts[0] != want[0] {
		t.Fatalf("got %+v, want %+v", got.Conflicts, want)
	}
}

func TestHandleCredentialMigrationConflicts_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	rec := httptest.NewRecorder()
	s.handleCredentialMigrationConflicts(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialByPath_ResolveMigrationConflict(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(newCoverageCredentialService()))
	for name, tc := range map[string]struct {
		method, path, body string
		want               int
	}{
		"import":       {http.MethodPost, "/v1/credentials/db/migration-resolve", `{"resolution":"import"}`, http.StatusNoContent},
		"missing":      {http.MethodPost, "/v1/credentials/missing/migration-resolve", `{"resolution":"discard"}`, http.StatusNotFound},
		"bad body":     {http.MethodPost, "/v1/credentials/db/migration-resolve", `{`, http.StatusBadRequest},
		"wrong method": {http.MethodGet, "/v1/credentials/db/migration-resolve", ``, http.StatusMethodNotAllowed},
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			s.handleCredentialByPath(rec, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
			assertStatus(t, rec, tc.want)
		})
	}
}

func TestHandleCredentialResolveMigrationConflict_NilServiceAndEmptyName(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	rec := httptest.NewRecorder()
	s.handleCredentialResolveMigrationConflict(rec, httptest.NewRequest(http.MethodPost, "/", nil), "db")
	assertStatus(t, rec, http.StatusNotImplemented)

	s = NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(newCoverageCredentialService()))
	rec = httptest.NewRecorder()
	s.handleCredentialResolveMigrationConflict(rec, httptest.NewRequest(http.MethodPost, "/", nil), "")
	assertStatus(t, rec, http.StatusBadRequest)
}

// credErrMapService fails the rotation-policy and migration-conflict verbs
// with err, so a table test can pin the status each typed error maps to.
type credErrMapService struct {
	*coverageCredentialService
	err error
}

func (m *credErrMapService) CredentialSetRotationPolicy(context.Context, string, credentials.RotationPolicy) error {
	return m.err
}

func (m *credErrMapService) CredentialRotationPolicy(context.Context, string) (*service.CredentialRotationPolicyStatus, error) {
	return nil, m.err
}

func (m *credErrMapService) CredentialMigrationConflicts(context.Context) ([]credentials.CredentialMigrationConflictError, error) {
	return nil, m.err
}

func (m *credErrMapService) CredentialResolveMigrationConflict(context.Context, string, credentials.MigrationResolution) error {
	return m.err
}

// credentialTypedErrorStatuses is the REST status of every credential typed
// error the rotation-policy and migration-conflict verbs can carry
// (docs/credentials/api.md, "Status and error mapping"). The last three are
// raised only at boot or by the scheduler, never by a verb; they keep the
// default internal class, the same on every transport.
var credentialTypedErrorStatuses = []struct {
	name string
	err  error
	want int
}{
	{"invalid rotation policy", &credentials.InvalidRotationPolicyError{Reason: "x"}, http.StatusBadRequest},
	{"invalid resolution", credentials.ErrInvalidMigrationResolution, http.StatusBadRequest},
	{"conflict not found", credentials.ErrMigrationConflictNotFound, http.StatusNotFound},
	{"credential not found", credentials.ErrCredentialNotFound, http.StatusNotFound},
	{"meta contended", credentials.ErrRotationMetaContended, http.StatusConflict},
	{"no value source", credentials.ErrNoRotationValueSource, http.StatusInternalServerError},
	{"layout conflict", &credentials.LayoutConflictError{Names: []string{"a"}}, http.StatusInternalServerError},
	{"migration conflict", &credentials.CredentialMigrationConflictError{Name: "a", Value: true}, http.StatusInternalServerError},
}

func TestHandleCredential_RotationAndConflictVerbs_TypedErrorStatus(t *testing.T) {
	verbs := []struct{ method, path, body string }{
		{http.MethodPut, "/v1/credentials/db/rotation-policy", `{"enabled":false}`},
		{http.MethodGet, "/v1/credentials/db/rotation-policy", ``},
		{http.MethodGet, "/v1/credentials/migration-conflicts", ``},
		{http.MethodPost, "/v1/credentials/db/migration-resolve", `{"resolution":"import"}`},
	}
	for _, tc := range credentialTypedErrorStatuses {
		for _, v := range verbs {
			t.Run(tc.name+" "+v.method+" "+v.path, func(t *testing.T) {
				s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
					WithCredentialService(&credErrMapService{coverageCredentialService: newCoverageCredentialService(), err: tc.err}))
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(v.method, v.path, strings.NewReader(v.body))
				if v.path == "/v1/credentials/migration-conflicts" {
					s.handleCredentialMigrationConflicts(rec, req)
				} else {
					s.handleCredentialByPath(rec, req)
				}
				assertStatus(t, rec, tc.want)
			})
		}
	}
}

// TestHandleCredentialResolveMigrationConflict_RefusesUnknownResolution pins
// that a resolution other than import or discard reaches the service, whose
// ErrInvalidMigrationResolution is a 400, and an empty name is a 400 before
// the body is read.
func TestHandleCredentialResolveMigrationConflict_RefusesUnknownResolution(t *testing.T) {
	var got credentials.MigrationResolution
	svc := &resolveRecordingService{coverageCredentialService: newCoverageCredentialService(), got: &got}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithCredentialService(svc))
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, httptest.NewRequest(http.MethodPost, "/v1/credentials/db/migration-resolve",
		strings.NewReader(`{"resolution":"merge"}`)))
	assertStatus(t, rec, http.StatusBadRequest)
	if got != "merge" {
		t.Fatalf("service saw resolution %q, want merge", got)
	}
	rec = httptest.NewRecorder()
	s.handleCredentialResolveMigrationConflict(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"resolution":"import"}`)), "")
	assertStatus(t, rec, http.StatusBadRequest)
}

// resolveRecordingService records the resolution it is given and refuses any
// but import or discard, as credentials.CredentialService does.
type resolveRecordingService struct {
	*coverageCredentialService
	got *credentials.MigrationResolution
}

func (m *resolveRecordingService) CredentialResolveMigrationConflict(_ context.Context, _ string, how credentials.MigrationResolution) error {
	*m.got = how
	if how != credentials.MigrationImport && how != credentials.MigrationDiscard {
		return credentials.ErrInvalidMigrationResolution
	}
	return nil
}

func TestHandleCredentialByPath_DispatchGC(t *testing.T) {
	svc := newCoverageCredentialService()
	called := false
	svc.gcFn = func(_ context.Context, _ string) (int, error) {
		called = true
		return 0, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/k/gc", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusOK)
	if !called {
		t.Error("gcFn not invoked")
	}
}

// TestHandleCredentialByPath_LifecycleUnsupported pins that every lifecycle
// verb answers 501 through the error classifier when the credential service
// has no lifecycle support.
func TestHandleCredentialByPath_LifecycleUnsupported(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(newCoverageCredentialService()))
	for op, method := range credentialLifecycleOps {
		t.Run(op, func(t *testing.T) {
			req := httptest.NewRequest(method, "/v1/credentials/k/"+op, nil)
			rec := httptest.NewRecorder()
			s.handleCredentialByPath(rec, req)
			assertStatus(t, rec, http.StatusNotImplemented)
		})
	}
}

func TestHandleCredentialByPath_DispatchListVersions(t *testing.T) {
	svc := newCoverageCredentialService()
	called := false
	svc.listVersionsFn = func(_ context.Context, _ string) ([]credentials.CredentialVersion, error) {
		called = true
		return []credentials.CredentialVersion{}, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusOK)
	if !called {
		t.Error("listVersionsFn not invoked")
	}
}

func TestHandleCredentialByPath_DispatchRetrieveVersion(t *testing.T) {
	svc := newCoverageCredentialService()
	called := false
	svc.retrieveVersionFn = func(_ context.Context, _ string, version uint64) ([]byte, error) {
		called = true
		if version != 5 {
			t.Errorf("version = %d, want 5", version)
		}
		return []byte("v"), nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/5", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusOK)
	if !called {
		t.Error("retrieveVersionFn not invoked")
	}
}

func TestHandleCredentialByPath_MethodNotAllowed(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPut, "/v1/credentials/k", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusMethodNotAllowed)
}

func TestHandleCredentialByPath_RotateMethodNotAllowed(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/rotate", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusMethodNotAllowed)
}

func TestHandleCredentialByPath_UnknownOp(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/bogus", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleCredentialByPath_TooDeep(t *testing.T) {
	svc := newCoverageCredentialService()
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/3/extra", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialByPath(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}

// ---------------------------------------------------------------------------
// mapHTTPError
// ---------------------------------------------------------------------------

func TestMapCredentialHTTPError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"not found", credentials.ErrCredentialNotFound, http.StatusNotFound},
		{"enumeration", credentials.ErrEnumerationNotSupported, http.StatusNotImplemented},
		{"version not found", credentials.ErrVersionNotFound, http.StatusNotFound},
		{"version expired", credentials.ErrVersionExpired, http.StatusNotFound},
		{"grace negative", credentials.ErrInvalidGracePeriod, http.StatusBadRequest},
		{"empty name", credentials.ErrEmptyCredentialName, http.StatusBadRequest},
		{"empty value", credentials.ErrEmptyCredentialValue, http.StatusBadRequest},
		{"invalid strategy", credentials.ErrInvalidStrategy, http.StatusInternalServerError},
		{"unknown", errors.New("boom"), http.StatusInternalServerError},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := mapHTTPError(c.err)
			if got != c.want {
				t.Errorf("mapHTTPError(%v) = %d, want %d", c.err, got, c.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Binary (non-UTF-8) round-trip
// ---------------------------------------------------------------------------

// TestHandleCredentialSubmitRetrieveVersion_BinaryRoundTrip proves the submit
// request body decodes a base64 value to raw bytes before reaching the service
// and the retrieve-version response re-encodes the raw bytes as base64, so a
// non-UTF-8 credential survives the JSON REST wire byte-for-byte.
func TestHandleCredentialSubmitRetrieveVersion_BinaryRoundTrip(t *testing.T) {
	var stored []byte
	svc := newCoverageCredentialService()
	svc.submitFn = func(_ context.Context, _ string, v []byte) error {
		stored = append([]byte(nil), v...)
		return nil
	}
	svc.retrieveVersionFn = func(_ context.Context, _ string, _ uint64) ([]byte, error) {
		return stored, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithCredentialService(svc))

	body, err := json.Marshal(credentialSubmitRequest{Name: "k", Value: nonUTF8CredentialValue})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	// The wire body must carry the value as base64, never the raw bytes.
	if !strings.Contains(string(body), base64.StdEncoding.EncodeToString(nonUTF8CredentialValue)) {
		t.Fatalf("submit body is not base64-encoded: %s", body)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/submit", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	s.handleCredentialSubmit(rec, req)
	assertStatus(t, rec, http.StatusNoContent)
	if !bytes.Equal(stored, nonUTF8CredentialValue) {
		t.Fatalf("service received %#v, want %#v", stored, nonUTF8CredentialValue)
	}

	rreq := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/versions/0", nil)
	rrec := httptest.NewRecorder()
	s.handleCredentialRetrieveVersion(rrec, rreq, "k", "0")
	assertStatus(t, rrec, http.StatusOK)

	var resp transport.CredentialRetrieveVersionResponse
	if err := json.NewDecoder(rrec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !bytes.Equal(resp.Value, nonUTF8CredentialValue) {
		t.Errorf("round-tripped value = %#v, want %#v", resp.Value, nonUTF8CredentialValue)
	}
}

// TestHandleCredentialStoreRetrieve_BinaryRoundTrip proves the store request
// body and the retrieve (value) response both carry the credential as a base64
// []byte field, preserving non-UTF-8 content byte-for-byte.
func TestHandleCredentialStoreRetrieve_BinaryRoundTrip(t *testing.T) {
	var stored []byte
	svc := newCoverageCredentialService()
	svc.storeFn = func(_ context.Context, _ string, v []byte) error {
		stored = append([]byte(nil), v...)
		return nil
	}
	svc.retrieveFn = func(_ context.Context, _ string) ([]byte, error) {
		return stored, nil
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithCredentialService(svc))

	body, err := json.Marshal(credentialStoreRequest{Name: "k", Value: nonUTF8CredentialValue})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/store", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	s.handleCredentialStore(rec, req)
	assertStatus(t, rec, http.StatusNoContent)
	if !bytes.Equal(stored, nonUTF8CredentialValue) {
		t.Fatalf("service received %#v, want %#v", stored, nonUTF8CredentialValue)
	}

	rreq := httptest.NewRequest(http.MethodGet, "/v1/credentials/k/value", nil)
	rrec := httptest.NewRecorder()
	s.handleCredentialRetrieve(rrec, rreq, "k")
	assertStatus(t, rrec, http.StatusOK)

	var resp credentialValueResponse
	if err := json.NewDecoder(rrec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !bytes.Equal(resp.Value, nonUTF8CredentialValue) {
		t.Errorf("round-tripped value = %#v, want %#v", resp.Value, nonUTF8CredentialValue)
	}
}

func TestHandleCredentialSubmit_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/submit", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	s.handleCredentialSubmit(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialSubmit_BadBody(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(newCoverageCredentialService()))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/submit", strings.NewReader(`bad`))
	rec := httptest.NewRecorder()
	s.handleCredentialSubmit(rec, req)
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCredentialSubmit_ServiceError(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.submitFn = func(_ context.Context, _ string, _ []byte) error {
		return &service.KeyNotFoundError{Key: "k"}
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials/submit", strings.NewReader(`{"name":"k","value":"dg=="}`))
	rec := httptest.NewRecorder()
	s.handleCredentialSubmit(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleCredentialStrategy_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/strategy", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialStrategy(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialStrategy_Success(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(newCoverageCredentialService()))
	req := httptest.NewRequest(http.MethodGet, "/v1/credentials/strategy", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialStrategy(rec, req)
	assertStatus(t, rec, http.StatusOK)
	var resp map[string]string
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp["strategy"] != "manual" {
		t.Errorf("strategy = %q, want 'manual'", resp["strategy"])
	}
}

func TestHandleCredentialDelete_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodDelete, "/v1/credentials/mykey", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialDelete(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCredentialDelete_ServiceError(t *testing.T) {
	svc := newCoverageCredentialService()
	svc.deleteFn = func(_ context.Context, _ string) error {
		return &service.KeyNotFoundError{Key: "k"}
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithCredentialService(svc))
	req := httptest.NewRequest(http.MethodDelete, "/v1/credentials/mykey", nil)
	rec := httptest.NewRecorder()
	s.handleCredentialDelete(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}
