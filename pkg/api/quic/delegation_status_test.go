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

package quic

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A delegation refused by the service, and a mint, renewal or delete that
// finds no standing policy, reach the client classified, not as Internal.
func TestMapServiceError_ClassifiesDelegationRefusals(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want uint16
	}{
		{"denied", &service.DelegationDeniedError{Reason: "a delegated caller cannot delegate"}, wire.StatusPermissionDenied},
		{"no policy", &service.DelegationPolicyNotFoundError{TenantID: "acme", Principal: "billing"}, wire.StatusNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if status, _ := mapServiceError(tc.err); status != tc.want {
				t.Fatalf("status = %d, want %d", status, tc.want)
			}
		})
	}
}
