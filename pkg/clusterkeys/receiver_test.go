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

package clusterkeys

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
)

// TestHTTPCodeForOpenErr_SuiteRefusals verifies that the refusals of an
// envelope's suite have the status of a failed decryption, so the status does
// not tell a peer which suites the node offers or approves.
func TestHTTPCodeForOpenErr_SuiteRefusals(t *testing.T) {
	want := httpCodeForOpenErr(keydelivery.ErrDecrypt)
	for name, err := range map[string]error{
		"suite not offered":  keydelivery.ErrSuiteNotOffered,
		"suite not approved": &keydelivery.SuiteNotApprovedError{Name: keydelivery.KEMP256},
	} {
		if got := httpCodeForOpenErr(err); got != want {
			t.Errorf("%s: status %d, want %d as for ErrDecrypt", name, got, want)
		}
	}
}
