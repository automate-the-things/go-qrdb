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

package sdk

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A consumer matches the service's signed-init refusals through the SDK
// aliases alone, without importing pkg/tenant.
func TestServiceTenantSignedInitErrors_MatchThroughAliases(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		target any
	}{
		{"signed init", &tenant.SignedInitError{TenantID: "acme", Reason: tenant.SignedInitUnknown}, new(*ServiceTenantSignedInitError)},
		{"field required", &tenant.SignedInitFieldRequiredError{Field: "signature"}, new(*ServiceTenantSignedInitFieldRequiredError)},
		{"too many", &tenant.TooManySignedInitsError{Limit: 1}, new(*ServiceTenantTooManySignedInitsError)},
		{"unsupported", &tenant.SignedInitUnsupportedError{TenantID: "acme"}, new(*ServiceTenantSignedInitUnsupportedError)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := fmt.Errorf("transport: %w", tc.err)
			if !errors.As(wrapped, tc.target) {
				t.Fatalf("errors.As(%v) through the alias = false", tc.err)
			}
		})
	}
}

func TestServiceTenantSignedInitReasons_AreTheServiceValues(t *testing.T) {
	if ServiceTenantSignedInitUnknown != tenant.SignedInitUnknown || ServiceTenantSignedInitExpired != tenant.SignedInitExpired {
		t.Fatal("the re-exported reasons must be the service's values")
	}
	if ServiceTenantSignedInitTTL != tenant.SignedInitTTL || ServiceTenantSignedInitTTL <= 0 {
		t.Fatalf("ServiceTenantSignedInitTTL = %v", ServiceTenantSignedInitTTL)
	}
	var e error = &ServiceTenantSignedInitError{TenantID: "acme", Reason: ServiceTenantSignedInitExpired}
	if e.Error() == "" {
		t.Fatal("a refusal must describe itself")
	}
}
