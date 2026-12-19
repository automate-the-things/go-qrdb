// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"context"
	"maps"
	"slices"

	"github.com/jeremyhahn/go-qrdb/internal/builtinrule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// ServeSealedWindow brings up the pre-boot sealed-window listener for a
// node that was constructed in the sealed state: an API-only
// multi-protocol server exposing ONLY the seal-related endpoints
// (barrier status / initialize / unseal, ceremony, credentials) gated by
// the canonical sealed-window allowlist. It mirrors the qrdbd daemon's
// boot-time unseal listener for SDK embedders.
//
// The function blocks until the barrier is unsealed (operator-driven
// through the listener or any other path) or ctx is canceled. On unseal
// the listener is stopped and nil is returned; the caller then completes
// the boot with n.Unseal(ctx, creds) — the barrier is already unsealed,
// so Unseal proceeds directly to the data-plane build. On cancellation
// *server.SealedWindowCanceledError is returned.
//
// Ceremony enclave state is preserved exactly as the daemon preserves
// it: the listener serves the node's own seal-service instances
// (n.Services().Barrier / .Ceremony / .Credential), and those same
// instances are reused by the post-unseal boot, so officer registrations
// and enclave-held pending shares made during the sealed window survive
// the listener teardown.
//
// extraOpts are appended to the listener's server options; use them to
// supply TLS (server.WithTLS), a ceremony CA (server.WithCeremonyCA), or
// any other composition option. When the node is not sealed (seal
// disabled or already unsealed) the call is a no-op and returns nil.
func ServeSealedWindow(ctx context.Context, n *Node, extraOpts ...server.ServerOption) error {
	if n == nil {
		return &ConfigError{Field: "node", Message: "must not be nil"}
	}
	if !n.IsSealed() {
		return nil
	}
	cfg := n.sealedWindowConfig()
	if cfg == nil {
		return &ConfigError{Field: "node", Message: "sealed node has no pending boot configuration"}
	}
	// The sealed-window listener is the node's first: its method rules are
	// fixed and refused before it binds, with authentication disabled or
	// enabled (refuseSealedWindowMethodRules, #2632). A refusal releases the sockets the caller handed over in
	// extraOpts, as Server.Start's failed-start cleanup would: the listener
	// never took them, and they are not among the node's own sockets that
	// Node.Close closes.
	if err := n.refuseSealedWindowMethodRules(cfg); err != nil {
		for _, c := range server.PreboundSockets(extraOpts...) {
			_ = c.Close()
		}
		return err
	}

	return server.ServeSealedWindow(ctx, cfg, n.barrier.Load(), n.sealedWindowOptions(extraOpts)...)
}

// refuseSealedWindowMethodRules refuses the node's method rules before the
// sealed-window listener binds. With authentication disabled it is
// refuseUnauthenticatedMethodRules. With it enabled the listener still
// charges no rule: it is built without the node's policy registry and admits
// no call through the node's rate limiter, so a rule would go unchecked while
// the window is open. A rule on a built-in operation -- a seal operation the
// window serves, such as BarrierStatus, included -- is refused first, in name
// order, with *ratelimit.BuiltinMethodRuleError, as the server's start refuses
// it. Otherwise the first rule, in name order, is refused with
// *ratelimit.UnenforcedMethodRuleError naming the first listener the window
// opens, in the server's start order; a window that opens none is let
// through. The rules are fixed either way (#2632).
func (n *Node) refuseSealedWindowMethodRules(cfg *qrdbconfig.Config) error {
	if !cfg.Auth.IsEnabled() {
		return n.refuseUnauthenticatedMethodRules(cfg)
	}
	rules := n.rateLimitPolicies.FreezeMethods()
	if len(rules) == 0 {
		return nil
	}
	methods := slices.Sorted(maps.Keys(rules))
	// A rule on a built-in operation is refused as the server's start
	// refuses it, whatever listener the window opens: no listener makes it
	// valid, and the refusal names the permission or service throttle that
	// applies instead (plan 2357).
	for _, method := range methods {
		if err := builtinrule.Refusal(method); err != nil {
			return err
		}
	}
	transport, ok := sealedWindowFirstListener(cfg)
	if !ok {
		return nil
	}
	return &ratelimit.UnenforcedMethodRuleError{Method: methods[0], Transport: string(transport)}
}

// sealedWindowFirstListener names the first listener, in the server's start
// order, that the sealed-window listener opens for cfg. The window serves no
// SQL wire protocol.
func sealedWindowFirstListener(cfg *qrdbconfig.Config) (middleware.Transport, bool) {
	for _, l := range []struct {
		on        bool
		transport middleware.Transport
	}{
		{cfg.Protocols.REST, middleware.TransportREST},
		{cfg.Protocols.GRPC, middleware.TransportGRPC},
		{cfg.Protocols.QUIC, middleware.TransportQUIC},
		{cfg.Protocols.Unix, middleware.TransportUnix},
		{cfg.Protocols.MCP, middleware.TransportMCP},
	} {
		if l.on {
			return l.transport, true
		}
	}
	return "", false
}

// sealedWindowConfig returns the *qrdbconfig.Config captured by the
// pending (sealed) boot, or nil when the node has no pending boot.
func (n *Node) sealedWindowConfig() *qrdbconfig.Config {
	if n.pendingStandalone != nil {
		return n.pendingStandalone.cfg
	}
	if n.pendingClustered != nil {
		return n.pendingClustered.cfg
	}
	return nil
}

// sealedWindowOptions assembles the sealed-window listener's options: the
// node's own seal-service instances, its barrier registry and PIN backend —
// what the daemon's sealed window serves — then the caller's extraOpts.
// Without the PIN backend every SO-PIN-gated endpoint on the listener would
// fail closed.
func (n *Node) sealedWindowOptions(extraOpts []server.ServerOption) []server.ServerOption {
	var opts []server.ServerOption
	if svcNode := n.svcNode.Load(); svcNode != nil {
		if svcNode.Barrier != nil {
			opts = append(opts, server.WithBarrierService(svcNode.Barrier))
		}
		if svcNode.Ceremony != nil {
			opts = append(opts, server.WithCeremonyService(svcNode.Ceremony))
		}
		if svcNode.Credential != nil {
			opts = append(opts, server.WithCredentialService(svcNode.Credential))
		}
	}
	if barrierRegistry := n.barrierRegistry.Load(); barrierRegistry != nil {
		opts = append(opts, server.WithBarrierRegistry(barrierRegistry))
	}
	if backend := n.pinBackend(extraOpts); backend != nil {
		opts = append(opts, server.WithPINBackend(backend))
	}
	return append(opts, extraOpts...)
}
