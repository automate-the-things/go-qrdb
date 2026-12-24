// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package middleware

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
)

// AuthenticateQUIC performs authentication for a QUIC request. The
// context must already contain TLS state injected via auth.WithTLSState.
// Returns an enriched context with the authenticated identity on success.
func (m *AuthMiddleware) AuthenticateQUIC(ctx context.Context) (context.Context, error) {
	ctx, _, authnErr := m.authenticate(ctx)
	if authnErr != nil {
		return ctx, authnErr
	}
	return ctx, nil
}

// AuthenticateQUICOnBehalf authenticates a QUIC request a cluster peer
// forwarded on a caller's behalf (wire.MethodOnBehalf): the peer must present
// a verified cluster node certificate (onBehalfPeerGate), and the assertion
// must be bound to the inner method and payload. The returned context
// carries the ORIGINAL caller's identity, with roles this node resolves. The
// context must already carry the connection's TLS state (auth.WithTLSState).
func (m *AuthMiddleware) AuthenticateQUICOnBehalf(ctx context.Context, method string, payload []byte, assertion, sig string) (context.Context, error) {
	chains, err := auth.ResolveVerifiedChains(ctx, auth.TLSStateFromContext(ctx), m.issuerVerifier)
	if err != nil {
		return ctx, err
	}
	if gerr := m.onBehalfPeerGate(ctx, chains); gerr != nil {
		return ctx, gerr
	}
	ctx, _, err = m.authenticateOnBehalfBinding(ctx, chains[0][0], assertion, sig, forward.RPCBinding("quic", method, payload))
	return ctx, err
}

// AuthorizeQUIC checks whether the authenticated caller in the context has
// permission for the given QUIC method. Per-method permissions come from the
// QUICMethodRegistry the QUIC server populates at handler-registration time —
// the single source of truth that replaced the old static quicPermissions
// table. DEFAULT-DENY: every dispatched method must carry a registered
// permission; an unregistered method (or a nil registry) is rejected rather
// than treated as public, so a newly-added handler cannot silently become
// unauthorized.
//
// The decision is Admit's. An unregistered method reaches it with no
// permission and is refused with *NoPermissionError, audited. method is the
// frame's: a module's is its full gRPC name, the name a method rate-limit rule
// takes; a built-in's is its QUIC name ("kv.Put"), which no method rule can
// name (ratelimit.BuiltinMethodRuleError).
//
// The permission is authorized in the caller's own tenant, the tenant the
// authenticated context is bound to. An operation that acts on a tenant its
// request names re-checks there itself (AuthorizeTenantTarget).
func (m *AuthMiddleware) AuthorizeQUIC(ctx context.Context, methods *QUICMethodRegistry, method string) error {
	perm, _ := methods.Lookup(method)
	return m.Admit(ctx, Call{Method: method, Transport: TransportQUIC, Permission: perm})
}
