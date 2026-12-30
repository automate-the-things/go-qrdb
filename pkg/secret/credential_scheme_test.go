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

package secret_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secret"
)

func TestCredentialResolver_Scheme(t *testing.T) {
	res := secret.NewCredentialResolver(nil)
	if res.Scheme() != "credential" {
		t.Errorf("Scheme() = %q, want credential", res.Scheme())
	}
}
