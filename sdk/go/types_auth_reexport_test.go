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

package sdk_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// Compile-time: the permitted-method surface crosses the SDK boundary as
// aliases of the canonical declarations, not as copies. A copy of the error
// type would compile here but fail these assignments.
var (
	_ func(*sdk.User, string) error       = sdk.CheckAuthMethod
	_ *authmw.AuthMethodNotPermittedError = (*sdk.AuthMethodNotPermittedError)(nil)
	_ error                               = (*sdk.AuthMethodNotPermittedError)(nil)
)

// TestSDK_AuthMethodTokensAreTheCanonicalOnes pins the tokens to the values
// the server compares against, and proves each is already in the normalized
// form the store writes — a token that normalization rewrote would never match
// a stored policy entry spelled with it.
func TestSDK_AuthMethodTokensAreTheCanonicalOnes(t *testing.T) {
	cases := []struct {
		sdkValue, pkgValue, want string
	}{
		{sdk.MethodMTLS, auth.MethodMTLS, "mtls"},
		{sdk.MethodPIV, auth.MethodPIV, "piv"},
		{sdk.MethodWebAuthn, auth.MethodWebAuthn, "webauthn"},
	}
	seen := make(map[string]bool, len(cases))
	for _, tc := range cases {
		if tc.sdkValue != tc.pkgValue || tc.sdkValue != tc.want {
			t.Errorf("sdk=%q pkg=%q, want %q", tc.sdkValue, tc.pkgValue, tc.want)
		}
		if seen[tc.sdkValue] {
			t.Errorf("token %q names two methods", tc.sdkValue)
		}
		seen[tc.sdkValue] = true

		normalized, err := sdk.NormalizeAuthMethods([]string{tc.sdkValue})
		if err != nil || len(normalized) != 1 || normalized[0] != tc.sdkValue {
			t.Errorf("NormalizeAuthMethods(%q) = %v, %v; want it unchanged", tc.sdkValue, normalized, err)
		}
	}
}

// TestSDK_CheckAuthMethod_EnforcesThePolicy is the consumer-side behaviour: a
// PIV ceremony layer enforces an account's policy through the SDK alone, and
// tells a refusal apart with errors.As on the re-exported type.
func TestSDK_CheckAuthMethod_EnforcesThePolicy(t *testing.T) {
	u := &sdk.User{Username: "erin", TenantID: "t1", AuthMethods: []string{sdk.MethodPIV}}

	if err := sdk.CheckAuthMethod(u, sdk.MethodPIV); err != nil {
		t.Fatalf("PIV refused against a PIV-only policy: %v", err)
	}

	err := sdk.CheckAuthMethod(u, sdk.MethodMTLS)
	var refused *sdk.AuthMethodNotPermittedError
	if !errors.As(err, &refused) {
		t.Fatalf("mTLS against a PIV-only policy: got %T (%v), want *AuthMethodNotPermittedError", err, err)
	}
	if refused.Method != sdk.MethodMTLS || refused.Username != "erin" {
		t.Errorf("refusal = %+v, want method mtls for erin", refused)
	}

	if err := sdk.CheckAuthMethod(&sdk.User{Username: "erin"}, sdk.MethodMTLS); err != nil {
		t.Errorf("an empty policy states no restriction, got %v", err)
	}
}

// TestSDK_AuthMethodVocabulary_FailsClosedOnWrite: the vocabulary crosses the
// boundary, a policy naming anything outside it is refused with the typed
// error (a validation error by unwrapping), and the comparison form does not
// validate, so a legacy stored entry cannot lock its account out.
func TestSDK_AuthMethodVocabulary_FailsClosedOnWrite(t *testing.T) {
	var _ *user.UnknownAuthMethodError = (*sdk.UserUnknownAuthMethodError)(nil)

	builtins := sdk.BuiltinAuthMethods()
	if want := []string{sdk.MethodMTLS, sdk.MethodPIV, sdk.MethodWebAuthn}; !slices.Equal(builtins, want) {
		t.Errorf("BuiltinAuthMethods() = %v, want %v", builtins, want)
	}
	for _, m := range builtins {
		if !sdk.IsBuiltinAuthMethod(m) {
			t.Errorf("IsBuiltinAuthMethod(%q) = false", m)
		}
	}

	_, err := sdk.NormalizeAuthMethods([]string{sdk.MethodPIV, "totp"})
	var unknown *sdk.UserUnknownAuthMethodError
	if !errors.As(err, &unknown) || unknown.Method != "totp" {
		t.Fatalf("err = %v, want *UserUnknownAuthMethodError for totp", err)
	}
	var ve *sdk.UserValidationError
	if !errors.As(err, &ve) {
		t.Errorf("the refusal is not a *UserValidationError: %v", err)
	}

	if got := sdk.CanonicalAuthMethod(" Legacy-OTP "); got != "legacy-otp" {
		t.Errorf("CanonicalAuthMethod = %q", got)
	}
	legacy := &sdk.User{Username: "carol", AuthMethods: []string{"legacy-otp"}}
	if err := sdk.CheckAuthMethod(legacy, "legacy-otp"); err != nil {
		t.Errorf("a legacy stored policy locked its own method out: %v", err)
	}
}

// The peer-credential re-exports are identical to pkg/auth's: a pointer of
// one type converts to the other only when the alias is the same type, and
// each function value assigns only to pkg/auth's own signature.
var (
	_ *auth.PeerCredential                                                 = (*sdk.PeerCredential)(nil)
	_ *auth.PeerCredentialMapping                                          = (*sdk.PeerCredentialMapping)(nil)
	_ *auth.PeerCredentialAuthenticator                                    = (*sdk.PeerCredentialAuthenticator)(nil)
	_ func(context.Context, auth.PeerCredential) context.Context           = sdk.WithPeerCredential
	_ func(context.Context) (auth.PeerCredential, bool)                    = sdk.PeerCredentialFromContext
	_ func([]auth.PeerCredentialMapping) *auth.PeerCredentialAuthenticator = sdk.NewPeerCredentialAuthenticator
	_ auth.Authenticator                                                   = (*sdk.PeerCredentialAuthenticator)(nil)
)

func TestSDK_PeerCredentialReexportsAreTheServersOwn(t *testing.T) {
	if sdk.MethodPeerCred != auth.MethodPeerCred {
		t.Fatalf("sdk.MethodPeerCred = %q, want pkg/auth's %q", sdk.MethodPeerCred, auth.MethodPeerCred)
	}

	// A credential bound through one package reads back through the other.
	want := sdk.PeerCredential{UID: 1000, GID: 100, PID: 42}
	got, ok := auth.PeerCredentialFromContext(sdk.WithPeerCredential(context.Background(), want))
	if !ok || got != want {
		t.Fatalf("pkg/auth read %+v (bound %v) from sdk.WithPeerCredential, want %+v", got, ok, want)
	}
	got, ok = sdk.PeerCredentialFromContext(auth.WithPeerCredential(context.Background(), want))
	if !ok || got != want {
		t.Fatalf("sdk read %+v (bound %v) from auth.WithPeerCredential, want %+v", got, ok, want)
	}
	if _, ok := sdk.PeerCredentialFromContext(context.Background()); ok {
		t.Fatal("sdk.PeerCredentialFromContext reported a credential on a bare context")
	}
}
