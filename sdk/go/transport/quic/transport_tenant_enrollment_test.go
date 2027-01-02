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
	"context"
	"testing"

	quicserver "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollmenttest"
)

// enrollmentAdmin reports active as the active cluster features.
type enrollmentAdmin struct {
	roundTripAdmin
	active []string
}

func (a enrollmentAdmin) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	return &capabilities.Capabilities{KV: true, ActiveFeatures: a.active}, nil
}

func TestTenantEnrollment(t *testing.T) {
	enrollmenttest.RunRemote(t, func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service, active []string) enrollmenttest.Client {
		t.Helper()
		serverCfg, clientCfg := e2eTLS(t)
		return startRoundTripServerAdmin(t, enrollmentAdmin{active: active}, serverCfg, clientCfg, quicserver.WithTenantService(tenants), quicserver.WithTenantEnrollment(svc))
	})
}
