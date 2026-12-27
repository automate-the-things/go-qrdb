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
	"crypto/tls"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestPublicHealth_RateLimited_QUIC drives admin.Health on a real QUIC
// listener from a caller with no client certificate: the method needs no
// login (publicverbs.Table), and with a one-token bucket on the table's
// RateLimit dimension the first call is served and the second is refused
// StatusResourceExhausted.
func TestPublicHealth_RateLimited_QUIC(t *testing.T) {
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	bundle := generateMutualTLS(t)
	serverCfg := bundle.serverCfg.Clone()
	serverCfg.ClientAuth = tls.VerifyClientCertIfGiven
	bundle.serverCfg = serverCfg
	mw := authmw.New(
		&noopAuthorizer{},
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(auth.NewMTLSAuthenticator()),
		authmw.WithRateLimiter(limiter),
		authmw.WithRateLimitPolicies(authtest.OneToken(publicverbs.Table[publicverbs.VerbHealth].RateLimit)),
	)
	env := startMutualTLSServer(t, &mockKVService{}, &mockAdminService{}, bundle, WithAuthMiddleware(mw))
	certless := bundle.clientCfg.Clone()
	certless.Certificates = nil
	conn := (&integrationEnv{srv: env.srv, clientCfg: certless}).dialServer(t)

	method := publicverbs.Table[publicverbs.VerbHealth].QUIC
	if _, status, _ := roundTrip(t, conn, method, 1, nil); status != wire.StatusOK {
		t.Fatalf("first %s status = %d, want StatusOK (%d)", method, status, wire.StatusOK)
	}
	if _, status, _ := roundTrip(t, conn, method, 2, nil); status != wire.StatusResourceExhausted {
		t.Fatalf("second %s status = %d, want StatusResourceExhausted (%d)", method, status, wire.StatusResourceExhausted)
	}
}
