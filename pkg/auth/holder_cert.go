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

	"github.com/jeremyhahn/go-qrdb/pkg/holderprofile"
)

// HolderProfileMetadataKey is the Identity.Metadata key the mTLS
// authenticator sets, to the profile, when the client certificate is a holder
// certificate. See IsHolderIdentity.
const HolderProfileMetadataKey = "holder_profile"

// HolderProfile reports the holder profile (holderprofile.Is) cert carries in
// any Subject OU, and
// whether it carries one. Every position is checked, not only the second: a
// certificate whose FIRST OU is a profile -- the layout before the ceremony CA
// set the tenant itself -- is a holder certificate too.
func HolderProfile(cert *x509.Certificate) (string, bool) {
	if cert == nil {
		return "", false
	}
	for _, ou := range cert.Subject.OrganizationalUnit {
		if holderprofile.Is(ou) {
			return ou, true
		}
	}
	return "", false
}

// IsHolderIdentity reports whether id authenticated with a holder
// certificate. Such an identity is never enriched from the user store.
func IsHolderIdentity(id *Identity) bool {
	return id != nil && id.Metadata[HolderProfileMetadataKey] != ""
}
