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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// activatingUserService is the package's mockUserService plus the two
// activation capabilities (user.PendingActivator, user.CertActivator), so a
// test drives POST /users/{id}/activate and
// /users/{id}/activate-with-cert-binding through the real dispatcher. The
// plain mockUserService implements neither: the store-cannot-activate case.
type activatingUserService struct {
	*mockUserService
	activatePendingFn  func(ctx context.Context, userID uint64) (*user.User, error)
	activateWithCertFn func(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*user.User, error)
}

func (m *activatingUserService) ActivatePending(ctx context.Context, userID uint64) (*user.User, error) {
	return m.activatePendingFn(ctx, userID)
}

func (m *activatingUserService) ActivateWithCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*user.User, error) {
	return m.activateWithCertFn(ctx, userID, thumbprint, notAfterUnix)
}

func postActivate(t *testing.T, svc user.UserServicer, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	srv := newAuthServer(svc, nil, nil)
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(http.MethodPost, path, nil)
	} else {
		req = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec
}

func TestHandleActivatePending_SuccessReturnsTheActivatedUser(t *testing.T) {
	var gotID uint64
	svc := &activatingUserService{
		mockUserService: &mockUserService{},
		activatePendingFn: func(_ context.Context, userID uint64) (*user.User, error) {
			gotID = userID
			return &user.User{ID: userID, Username: "alice"}, nil
		},
	}

	rec := postActivate(t, svc, "/users/1001/activate", "")

	assertStatus(t, rec, http.StatusOK)
	if gotID != 1001 {
		t.Fatalf("store got user id %d, want 1001", gotID)
	}
	if body := rec.Body.String(); !strings.Contains(body, "alice") {
		t.Fatalf("body must carry the activated user, got %q", body)
	}
}

func TestHandleActivatePending_ErrorStatuses(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"not pending", &user.AccountNotPendingError{ID: 1001, Lifecycle: "active"}, http.StatusConflict},
		{"concurrent update", &user.ConcurrentUpdateError{ID: 1001}, http.StatusConflict},
		{"not found", &user.UserNotFoundError{ID: 1001}, http.StatusNotFound},
		{"store error", &user.StoreError{Op: "activate_pending", Detail: "commit", Err: errors.New("disk")}, http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &activatingUserService{
				mockUserService:   &mockUserService{},
				activatePendingFn: func(context.Context, uint64) (*user.User, error) { return nil, tt.err },
			}

			rec := postActivate(t, svc, "/users/1001/activate", "")

			assertStatus(t, rec, tt.want)
			var notPending *user.AccountNotPendingError
			if errors.As(tt.err, &notPending) && !strings.Contains(rec.Body.String(), `"code":"ACCOUNT_NOT_PENDING"`) {
				t.Fatalf("body must carry the ACCOUNT_NOT_PENDING code, got %q", rec.Body.String())
			}
		})
	}
}

func TestHandleActivatePending_StoreWithoutActivationIsRefused(t *testing.T) {
	rec := postActivate(t, &mockUserService{}, "/users/1001/activate", "")

	if rec.Code < 400 {
		t.Fatalf("status = %d, want a refusal from a store that cannot activate", rec.Code)
	}
}

func TestHandleActivatePending_InvalidIDIs400(t *testing.T) {
	called := false
	svc := &activatingUserService{
		mockUserService: &mockUserService{},
		activatePendingFn: func(context.Context, uint64) (*user.User, error) {
			called = true
			return nil, nil
		},
	}

	rec := postActivate(t, svc, "/users/not-a-number/activate", "")

	assertStatus(t, rec, http.StatusBadRequest)
	if called {
		t.Fatal("an invalid id must not reach the store")
	}
}

func TestHandleActivateWithCertBinding_SuccessCarriesTheBinding(t *testing.T) {
	var gotID uint64
	var gotTP string
	var gotNotAfter int64
	svc := &activatingUserService{
		mockUserService: &mockUserService{},
		activateWithCertFn: func(_ context.Context, userID uint64, tp string, notAfter int64) (*user.User, error) {
			gotID, gotTP, gotNotAfter = userID, tp, notAfter
			return &user.User{ID: userID, Username: "alice"}, nil
		},
	}

	rec := postActivate(t, svc, "/users/1001/activate-with-cert-binding",
		`{"thumbprint":"AAAA","not_after_unix":4102444800}`)

	assertStatus(t, rec, http.StatusOK)
	if gotID != 1001 || gotTP != "AAAA" || gotNotAfter != 4102444800 {
		t.Fatalf("store got (%d, %q, %d), want (1001, AAAA, 4102444800)", gotID, gotTP, gotNotAfter)
	}
}

func TestHandleActivateWithCertBinding_ErrorStatuses(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"not pending", &user.AccountNotPendingError{ID: 1001, Lifecycle: "disabled"}, http.StatusConflict},
		{"concurrent update", &user.ConcurrentUpdateError{ID: 1001}, http.StatusConflict},
		{"hijack", &user.CertBindingConflictError{Thumbprint: "AAAA", BoundUserID: 7, TargetUserID: 1001}, http.StatusConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &activatingUserService{
				mockUserService:    &mockUserService{},
				activateWithCertFn: func(context.Context, uint64, string, int64) (*user.User, error) { return nil, tt.err },
			}

			rec := postActivate(t, svc, "/users/1001/activate-with-cert-binding", `{"thumbprint":"AAAA"}`)

			assertStatus(t, rec, tt.want)
		})
	}
}

func TestHandleActivateWithCertBinding_InvalidBodyIs400(t *testing.T) {
	called := false
	svc := &activatingUserService{
		mockUserService: &mockUserService{},
		activateWithCertFn: func(context.Context, uint64, string, int64) (*user.User, error) {
			called = true
			return nil, nil
		},
	}

	rec := postActivate(t, svc, "/users/1001/activate-with-cert-binding", `{not json`)

	assertStatus(t, rec, http.StatusBadRequest)
	if called {
		t.Fatal("an invalid body must not reach the store")
	}
}
