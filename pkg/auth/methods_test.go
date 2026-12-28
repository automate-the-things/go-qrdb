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

package auth

import (
	"slices"
	"testing"
)

func TestBuiltinAuthMethods(t *testing.T) {
	if got, want := BuiltinAuthMethods(), []string{MethodMTLS, MethodPIV, MethodPKCS11, MethodWebAuthn}; !slices.Equal(got, want) {
		t.Fatalf("BuiltinAuthMethods() = %v, want %v", got, want)
	}
	// The result is a copy: a caller editing it cannot widen the set.
	got := BuiltinAuthMethods()
	got[0] = "password"
	if IsBuiltinAuthMethod("password") {
		t.Fatal("editing BuiltinAuthMethods()'s result widened the built-in set")
	}
}

func TestIsBuiltinAuthMethod(t *testing.T) {
	for _, known := range []string{MethodMTLS, MethodPIV, MethodWebAuthn, MethodPKCS11} {
		if !IsBuiltinAuthMethod(known) {
			t.Errorf("IsBuiltinAuthMethod(%q) = false", known)
		}
	}
	// Exact comparison: canonicalization is the caller's step, and "fido2" is
	// a factor type, not a method.
	for _, unknown := range []string{"", "MTLS", " piv", "fido2", "totp", "oauth"} {
		if IsBuiltinAuthMethod(unknown) {
			t.Errorf("IsBuiltinAuthMethod(%q) = true", unknown)
		}
	}
}

func TestCanonicalAuthMethod_FoldsWithoutValidating(t *testing.T) {
	for in, want := range map[string]string{" MTLS ": "mtls", "WebAuthn": "webauthn", "Legacy-OTP": "legacy-otp", "  ": ""} {
		if got := CanonicalAuthMethod(in); got != want {
			t.Errorf("CanonicalAuthMethod(%q) = %q, want %q", in, got, want)
		}
	}
}
