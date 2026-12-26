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
	"crypto/x509"
	"crypto/x509/pkix"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/holderprofile"
)

func TestHolderProfile(t *testing.T) {
	tests := []struct {
		name    string
		ou      []string
		want    string
		holding bool
	}{
		{"tenant then custodian", []string{"acme", holderprofile.Custodian}, holderprofile.Custodian, true},
		{"tenant then security officer", []string{"system", holderprofile.SecurityOfficer}, holderprofile.SecurityOfficer, true},
		{"legacy layout, profile first", []string{holderprofile.Custodian}, holderprofile.Custodian, true},
		{"user certificate", []string{"acme"}, "", false},
		{"user profile is not a holder", []string{"system", "operator"}, "", false},
		{"no OU", nil, "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := HolderProfile(&x509.Certificate{Subject: pkix.Name{OrganizationalUnit: tc.ou}})
			if got != tc.want || ok != tc.holding {
				t.Errorf("HolderProfile = (%q, %v), want (%q, %v)", got, ok, tc.want, tc.holding)
			}
		})
	}
	if _, ok := HolderProfile(nil); ok {
		t.Error("a nil certificate is a holder certificate")
	}
}

func TestIsHolderIdentity(t *testing.T) {
	if IsHolderIdentity(nil) {
		t.Error("a nil identity is a holder")
	}
	if IsHolderIdentity(&Identity{Subject: "u"}) {
		t.Error("an identity with no metadata is a holder")
	}
	if !IsHolderIdentity(&Identity{Subject: "u", Metadata: map[string]string{HolderProfileMetadataKey: holderprofile.Custodian}}) {
		t.Error("a marked identity is not a holder")
	}
}
