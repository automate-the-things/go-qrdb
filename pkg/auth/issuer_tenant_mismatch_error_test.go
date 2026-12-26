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
	"errors"
	"strings"
	"testing"
)

// TestIssuerTenantMismatchError_Error pins the message for both the clean
// "no" case (Err nil) and the failed-lookup case (Err set), and that the
// empty tenant ID -- the system tenant -- is named explicitly rather than
// rendered as an unhelpful empty string.
func TestIssuerTenantMismatchError_Error(t *testing.T) {
	bare := &IssuerTenantMismatchError{TenantID: "acme"}
	if !strings.Contains(bare.Error(), `"acme"`) {
		t.Errorf("Error() = %q, want it to name tenant %q", bare.Error(), "acme")
	}

	wrapped := &IssuerTenantMismatchError{TenantID: "acme", Err: errors.New("barrier sealed")}
	if !strings.Contains(wrapped.Error(), "barrier sealed") {
		t.Errorf("Error() = %q, want it to include the cause", wrapped.Error())
	}

	system := &IssuerTenantMismatchError{}
	if !strings.Contains(system.Error(), "(system)") {
		t.Errorf("Error() = %q, want the empty tenant ID named as (system)", system.Error())
	}
}

// TestIssuerTenantMismatchError_Unwrap pins that the error matches
// ErrInvalidCertificate under errors.Is in both the bare and wrapped forms,
// and surfaces its own cause too when it has one.
func TestIssuerTenantMismatchError_Unwrap(t *testing.T) {
	bare := &IssuerTenantMismatchError{TenantID: "acme"}
	if !errors.Is(bare, ErrInvalidCertificate) {
		t.Error("bare IssuerTenantMismatchError does not match ErrInvalidCertificate")
	}

	cause := errors.New("barrier sealed")
	wrapped := &IssuerTenantMismatchError{TenantID: "acme", Err: cause}
	if !errors.Is(wrapped, ErrInvalidCertificate) {
		t.Error("wrapped IssuerTenantMismatchError does not match ErrInvalidCertificate")
	}
	if !errors.Is(wrapped, cause) {
		t.Error("wrapped IssuerTenantMismatchError does not match its own cause")
	}
}
