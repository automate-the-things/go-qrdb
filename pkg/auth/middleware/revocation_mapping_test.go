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

// This file carries NO build constraint and uses only stdlib plus pkg/auth,
// so it compiles under every tag set (go-qrdb#178).

package middleware

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// A revoked certificate is an authentication failure: the credential is no
// longer accepted. 401 / Unauthenticated, matching invalid_cert.
func TestMapAuthError_CertRevoked(t *testing.T) {
	if got := mapHTTPAuthError(auth.ErrCertificateRevoked); got != http.StatusUnauthorized {
		t.Errorf("mapHTTPAuthError(revoked) = %d, want %d", got, http.StatusUnauthorized)
	}
	if got := status.Code(mapGRPCAuthError(auth.ErrCertificateRevoked)); got != codes.Unauthenticated {
		t.Errorf("mapGRPCAuthError(revoked) = %v, want %v", got, codes.Unauthenticated)
	}
}

// A revocation check that could not run is NOT a denial: the certificate may
// be perfectly good and this node could not read replicated state. 503 /
// UNAVAILABLE tells a legitimate caller to retry instead of sending it off to
// re-enrol a credential that is fine.
func TestMapAuthError_RevocationCheckFailure(t *testing.T) {
	err := &auth.RevocationCheckError{Err: errors.New("kv read failed")}

	if got := mapHTTPAuthError(err); got != http.StatusServiceUnavailable {
		t.Errorf("mapHTTPAuthError(check failure) = %d, want %d", got, http.StatusServiceUnavailable)
	}
	if got := status.Code(mapGRPCAuthError(err)); got != codes.Unavailable {
		t.Errorf("mapGRPCAuthError(check failure) = %v, want %v", got, codes.Unavailable)
	}
}

// The authenticator chain wraps a non-AuthError in AuthChainError when every
// authenticator fails, so the mapping must survive that wrapping — otherwise
// the 503 silently degrades to the chain's 401.
func TestMapAuthError_RevocationCheckFailureThroughChain(t *testing.T) {
	err := &AuthChainError{Err: &auth.RevocationCheckError{Err: errors.New("kv read failed")}}

	if got := mapHTTPAuthError(err); got != http.StatusServiceUnavailable {
		t.Errorf("mapHTTPAuthError(wrapped) = %d, want %d", got, http.StatusServiceUnavailable)
	}
	if got := status.Code(mapGRPCAuthError(err)); got != codes.Unavailable {
		t.Errorf("mapGRPCAuthError(wrapped) = %v, want %v", got, codes.Unavailable)
	}
}

// TestMapAuthError_RevocationCheckFailureKeptPastPeerCredential runs the real
// chain wiring builds when a peer-credential mapping exists -- mTLS first, the
// peer-credential authenticator last -- on a request with no peer credential:
// the peer-credential decline must not turn the mTLS revocation-lookup
// failure (503 / UNAVAILABLE, retryable) into 401 / UNAUTHENTICATED.
func TestMapAuthError_RevocationCheckFailureKeptPastPeerCredential(t *testing.T) {
	_, _, err := declinedLaterMethodMiddleware(&auth.RevocationCheckError{Err: errors.New("kv read failed")}).Authenticate(context.Background())
	if err == nil {
		t.Fatal("Authenticate admitted a request no method authenticated")
	}
	if got := mapHTTPAuthError(err); got != http.StatusServiceUnavailable {
		t.Errorf("mapHTTPAuthError(%v) = %d, want %d", err, got, http.StatusServiceUnavailable)
	}
	if got := status.Code(mapGRPCAuthError(err)); got != codes.Unavailable {
		t.Errorf("mapGRPCAuthError(%v) = %v, want %v", err, got, codes.Unavailable)
	}
}
