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

package unix

import (
	"testing"

	unixserver "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollmenttest"
)

func TestTenantEnrollment(t *testing.T) {
	enrollmenttest.RunRemote(t, func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service, active []string) enrollmenttest.Client {
		t.Helper()
		admin := newMockAdminService()
		admin.activeFeatures = active
		tr, cleanup := startAuthServer(t, unixserver.WithAdminService(admin), unixserver.WithTenantService(tenants), unixserver.WithTenantEnrollment(svc))
		t.Cleanup(cleanup)
		return tr
	})
}
