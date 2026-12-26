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

package grpc

import "testing"

// WithCredentialService is the one ServerOption no served-RPC test in this
// package passes; the other options are exercised by the handler suites.
func TestWithCredentialService_StoresService(t *testing.T) {
	cred := &stubCredentialService{}
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0", WithCredentialService(cred))
	if srv.credentialSvc != cred {
		t.Fatalf("credentialSvc = %v, want %v", srv.credentialSvc, cred)
	}
}
