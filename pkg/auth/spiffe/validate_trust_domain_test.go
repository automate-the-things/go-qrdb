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

package spiffe

import (
	"errors"
	"strconv"
	"strings"
	"testing"
)

func TestValidateTrustDomain(t *testing.T) {
	for _, ok := range []string{"db.example.com", "example.org", "qrdb.cluster", "a-b.example", "acme_1", strings.Repeat("a", maxTrustDomainLen)} {
		if err := ValidateTrustDomain(ok); err != nil {
			t.Errorf("ValidateTrustDomain(%q) = %v, want nil", ok, err)
		}
	}
	cases := map[string]error{
		"":                            ErrTrustDomainEmpty,
		"   ":                         ErrTrustDomainInvalid,
		"DB.example.com":              ErrTrustDomainInvalid,
		"db.example.com:8443":         ErrTrustDomainInvalid,
		"db%2Eexample.com":            ErrTrustDomainInvalid,
		strings.Repeat("a", 256):      ErrTrustDomainInvalid,
		"db.example.com/tenant/other": ErrTrustDomainInvalid,
		"db.example.com?x=1":          ErrTrustDomainInvalid,
		"db.example.com#frag":         ErrTrustDomainInvalid,
		"user@db.example.com":         ErrTrustDomainInvalid,
		"db example com":              ErrTrustDomainInvalid,
	}
	for td, want := range cases {
		err := ValidateTrustDomain(td)
		if !errors.Is(err, want) {
			t.Errorf("ValidateTrustDomain(%q) = %v, want %v", td, err, want)
		}
		// The refusal carries the rejected value, verbatim.
		var tde *TrustDomainError
		if !errors.As(err, &tde) || tde.Value != td {
			t.Errorf("ValidateTrustDomain(%q) = %#v, want *TrustDomainError{Value: %q}", td, err, td)
			continue
		}
		if !strings.Contains(err.Error(), strconv.Quote(td)) {
			t.Errorf("message %q does not quote the rejected value %q", err.Error(), td)
		}
	}
}
