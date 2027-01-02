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

package rest

import (
	"context"
	"testing"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollmenttest"
)

// enrollmentAdmin reports active as the active cluster features.
type enrollmentAdmin struct {
	roundTripAdminStub
	active []string
}

func (a enrollmentAdmin) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	return &capabilities.Capabilities{KV: true, ActiveFeatures: a.active}, nil
}

func TestTenantEnrollment(t *testing.T) {
	enrollmenttest.RunRemote(t, func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service, active []string) enrollmenttest.Client {
		t.Helper()
		serverTLS, roots := generateRoundTripTLSConfig(t)
		srv := restserver.NewServer(nil, enrollmentAdmin{active: active}, "127.0.0.1:0",
			restserver.WithTenantService(tenants), restserver.WithTenantEnrollment(svc), restserver.WithTLS(serverTLS))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		return newRoundTripClient(t, "https://"+srv.Addr(), roots)
	})
}
