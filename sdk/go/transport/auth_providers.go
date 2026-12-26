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

package transport

// ---------------------------------------------------------------------------
// Phase 3 client providers
// ---------------------------------------------------------------------------
//
// The Phase 3 auth/identity clients (Permissions, RBAC, Factors, Login,
// Sessions) carry several method names that overlap with existing
// data-plane methods (List, Lookup, Verify, Remove, Revoke). To keep the
// embedded transport's flat method set unambiguous and to give the SDK a
// stable hand-off point, each phase-3 client is exposed via a provider
// accessor on the transport:
//
//	type PermissionProvider interface { PermissionClient() PermissionClient }
//	type RBACProvider       interface { RBACClient()       RBACClient }
//	type FactorProvider     interface { FactorClient()     FactorClient }
//	type LoginProvider      interface { LoginClient()      LoginClient }
//	type SessionProvider    interface { SessionClient()    SessionClient }
//
// SDK accessors type-assert the underlying transport against these
// providers; transports that don't expose a given client return nil
// from the SDK accessor. The embedded transport implements every
// provider; non-embedded transports (rest, grpc, mcp, quic, unix)
// return notImpl wrappers in Phase 3 and gain real implementations in
// Phase 4.

// PermissionProvider yields a PermissionClient. The embedded transport
// implements this; non-embedded transports return a notImpl wrapper
// until Phase 4 lands.
type PermissionProvider interface {
	PermissionClient() PermissionClient
}

// RBACProvider yields an RBACClient. The embedded transport implements
// it in process; every network transport (rest, grpc, unix, quic, mcp)
// implements it through NewRemoteRBACClient over the server's endpoints.
type RBACProvider interface {
	RBACClient() RBACClient
}

// FactorProvider yields a FactorClient. The embedded transport
// implements this; non-embedded transports return a notImpl wrapper
// until Phase 4 lands.
type FactorProvider interface {
	FactorClient() FactorClient
}

// LoginProvider yields a LoginClient. The embedded transport implements
// this; non-embedded transports return a notImpl wrapper until Phase 4
// lands.
type LoginProvider interface {
	LoginClient() LoginClient
}

// SessionProvider yields a SessionClient. The embedded transport
// implements this; non-embedded transports return a notImpl wrapper
// until Phase 4 lands.
type SessionProvider interface {
	SessionClient() SessionClient
}

// AuditProvider yields an AuditClient that can emit and query
// compliance-grade audit events. The embedded transport implements this
// when the node injects its AuditLogger; transports without an audit
// surface (or with no logger configured) cause the SDK accessor to
// return nil.
type AuditProvider interface {
	AuditClient() AuditClient
}
