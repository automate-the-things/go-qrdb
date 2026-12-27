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

package sdk

import (
	"context"
	"fmt"
	"reflect"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Client is the top-level QRDB SDK client. It wraps a transport and
// exposes typed KV and Admin service interfaces. The transport determines
// the communication mechanism (REST, gRPC, embedded, etc.).
type Client struct {
	transport transport.Transport
	closed    atomic.Bool
}

// NewClient creates a new SDK client using the given transport.
// The transport must already be constructed; use the appropriate
// transport package (rest, embedded, grpc) to create one.
// Returns an error if transport is nil.
func NewClient(t transport.Transport) (*Client, error) {
	if t == nil {
		return nil, &NilTransportError{}
	}
	return &Client{
		transport: t,
	}, nil
}

// Connect establishes the transport connection. For network transports
// this performs the initial handshake; for embedded transports this is
// a no-op.
func (c *Client) Connect(ctx context.Context) error {
	if c.closed.Load() {
		return &ClientClosedError{}
	}
	return c.transport.Connect(ctx)
}

// capability returns c's transport as T.
//
// Every accessor below asserts that the transport implements the capability
// interface it projects, and a transport that does not is a construction-time
// programming error -- NewClient takes a transport.Transport, a four-method
// interface, so nothing stops a caller passing one that implements no
// capability at all. This helper exists so that assertion is written once
// instead of ~25 times, and so the panic names the client method the caller
// actually called rather than only the interface it failed to satisfy.
//
// It PANICS, preserving exactly what the bare assertions it replaced did.
// Returning the zero value instead would convert an immediate, located failure
// into a nil-interface dereference somewhere later; UserAuthFactors is the one
// accessor that deliberately returns nil, and it documents that contract and
// asks callers to nil-check. Which of the two shapes the SDK should standardise
// on is an API question, filed separately -- this helper does not decide it.
func capability[T any](c *Client, method string) T {
	v, ok := any(c.transport).(T)
	if !ok {
		var want T
		panic("sdk: Client." + method + ": transport does not implement " +
			reflect.TypeOf(&want).Elem().String())
	}
	return v
}

// KV returns a KVClient for data-plane key-value operations.
func (c *Client) KV() transport.KVClient {
	return capability[transport.KVClient](c, "KV")
}

// Admin returns an AdminClient for control-plane cluster operations.
func (c *Client) Admin() transport.AdminClient {
	return capability[transport.AdminClient](c, "Admin")
}

// MVCC returns an MVCCClient for MVCC-aware key-value operations with
// revision tracking, lease attachment, and range queries.
func (c *Client) MVCC() transport.MVCCClient {
	return capability[transport.MVCCClient](c, "MVCC")
}

// Transaction returns a TransactionClient for atomic compare-and-swap
// transaction execution.
func (c *Client) Transaction() transport.TransactionClient {
	return capability[transport.TransactionClient](c, "Transaction")
}

// Batch returns a BatchClient for atomic batch operation execution.
func (c *Client) Batch() transport.BatchClient {
	return capability[transport.BatchClient](c, "Batch")
}

// Watch returns a WatchClient for event streaming on key changes.
func (c *Client) Watch() transport.WatchClient {
	return capability[transport.WatchClient](c, "Watch")
}

// Lease returns a LeaseClient for distributed lease management.
func (c *Client) Lease() transport.LeaseClient {
	return capability[transport.LeaseClient](c, "Lease")
}

// Lock returns a LockClient for distributed lock management with
// fencing tokens for safe distributed coordination.
func (c *Client) Lock() transport.LockClient {
	return capability[transport.LockClient](c, "Lock")
}

// Index returns an IndexClient for secondary index operations.
func (c *Client) Index() transport.IndexClient {
	return capability[transport.IndexClient](c, "Index")
}

// KVStore returns a kvstore.KVStore backed by the client's transport.
// This enables DAOs to operate transparently over any transport protocol
// (REST, gRPC, MCP, Unix, embedded). The returned store delegates KV
// operations to the transport's KVClient and index operations to its
// IndexClient.
func (c *Client) KVStore() KVStore {
	return &kvStoreAdapter{
		kv:    c.KV(),
		index: c.Index(),
	}
}

// TimeSeries returns a TimeSeriesClient for time-series data ingestion
// and querying.
func (c *Client) TimeSeries() transport.TimeSeriesClient {
	return capability[transport.TimeSeriesClient](c, "TimeSeries")
}

// Vector returns a VectorClient for vector database operations including
// namespace management, vector CRUD, similarity search, and index maintenance.
func (c *Client) Vector() transport.VectorClient {
	return capability[transport.VectorClient](c, "Vector")
}

// Vlog returns a VlogClient for the verifiable logs of the client's
// database: create, list, append, read, prove, sign, rotate and expire.
func (c *Client) Vlog() transport.VlogClient {
	return capability[transport.VlogClient](c, "Vlog")
}

// Users returns a UserClient for user management operations.
func (c *Client) Users() transport.UserClient {
	return capability[transport.UserClient](c, "Users")
}

// Groups returns a GroupClient for IAM group management operations.
func (c *Client) Groups() transport.GroupClient {
	return capability[transport.GroupClient](c, "Groups")
}

// Roles returns a RoleClient for role management operations.
func (c *Client) Roles() transport.RoleClient {
	return capability[transport.RoleClient](c, "Roles")
}

// Certs returns a CertClient for certificate management operations.
func (c *Client) Certs() transport.CertClient {
	return capability[transport.CertClient](c, "Certs")
}

// Invitations returns an InvitationClient for invitation self-enrolment:
// InviteUser (authenticated, the caller's own tenant) and RedeemInvitation
// (unauthenticated -- the one call a transport serves to an unconnected
// caller holding no credential at all).
func (c *Client) Invitations() transport.InvitationClient {
	return capability[transport.InvitationClient](c, "Invitations")
}

// SupportsInvitations reports whether the underlying transport carries
// invitation self-enrolment. Unlike the other capability interfaces, a
// caller (the CLI's "users invite") chooses the transport at RUN time, not
// at wiring time, so it checks here first rather than letting Invitations
// panic on a transport -- gRPC or the Unix socket, today -- that does not
// carry the verb yet.
func (c *Client) SupportsInvitations() bool {
	_, ok := c.transport.(transport.InvitationClient)
	return ok
}

// Database returns a DatabaseClient for database management operations
// including creation, inspection, listing, and deletion.
func (c *Client) Database() transport.DatabaseClient {
	return capability[transport.DatabaseClient](c, "Database")
}

// DEK returns a DEKClient for data encryption key management operations.
func (c *Client) DEK() transport.DEKClient {
	return capability[transport.DEKClient](c, "DEK")
}

// Barrier returns a BarrierClient for cryptographic barrier operations.
func (c *Client) Barrier() transport.BarrierClient {
	return capability[transport.BarrierClient](c, "Barrier")
}

// Ceremony returns a CeremonyClient for initialization ceremony operations
// including M-of-N officer enrollment and share distribution.
func (c *Client) Ceremony() transport.CeremonyClient {
	return capability[transport.CeremonyClient](c, "Ceremony")
}

// Credentials returns a CredentialClient for named credential management.
func (c *Client) Credentials() transport.CredentialClient {
	return capability[transport.CredentialClient](c, "Credentials")
}

// CredentialLifecycle returns the CredentialLifecycleClient for soft delete,
// undelete, version destroy, metadata and describe.
//
// A transport built before these verbs existed does not carry them. For such
// a transport it returns a *transport.CapabilityUnsupportedError rather than
// panicking, so a caller that picks its transport at run time can report the
// gap; Credentials still serves the older verbs on it.
func (c *Client) CredentialLifecycle() (transport.CredentialLifecycleClient, error) {
	lc, ok := c.transport.(transport.CredentialLifecycleClient)
	if !ok {
		return nil, &transport.CapabilityUnsupportedError{
			Message: fmt.Sprintf("credential lifecycle: transport %T does not carry it", c.transport),
		}
	}
	return lc, nil
}

// CredentialKeys returns the CredentialKeyClient for the rewrap and the status
// of the key that seals credentials at rest. Both serve the system tenant
// alone. For a transport that does not carry them it returns a
// *transport.CapabilityUnsupportedError, as CredentialLifecycle does.
func (c *Client) CredentialKeys() (transport.CredentialKeyClient, error) {
	kc, ok := c.transport.(transport.CredentialKeyClient)
	if !ok {
		return nil, &transport.CapabilityUnsupportedError{
			Message: fmt.Sprintf("credential keys: transport %T does not carry them", c.transport),
		}
	}
	return kc, nil
}

// ABACPolicies returns an ABACPolicyClient for the tenant's stored ABAC
// policy documents: create, get, list, update and delete.
func (c *Client) ABACPolicies() transport.ABACPolicyClient {
	return capability[transport.ABACPolicyClient](c, "ABACPolicies")
}

// Collections returns a CollectionClient for document collection
// management operations.
func (c *Client) Collections() transport.CollectionClient {
	return capability[transport.CollectionClient](c, "Collections")
}

// SealStore returns a SealStoreClient for the node's sealed named-secret
// store. The verbs are embedded-only (ruling 1234): on every remote
// transport each returns *transport.EmbeddedOnlyError
// (transport.ErrEmbeddedOnly); seal and unseal stay on Barrier().
func (c *Client) SealStore() transport.SealStoreClient {
	return capability[transport.SealStoreClient](c, "SealStore")
}

// AuthFactors returns an AuthFactorClient for custodian auth factor enrollment,
// challenge issuance, verification, listing, and revocation. This is the
// ceremony-time enrolment surface used by custodian unseal flows.
//
// For the user-side N-factor model (User -> []AuthFactor) per
// docs/auth-factors/architecture.md, use UserAuthFactors() instead.
func (c *Client) AuthFactors() transport.AuthFactorClient {
	return capability[transport.AuthFactorClient](c, "AuthFactors")
}

// UserAuthFactors returns the user-side N-factor client (M14 interface) per
// docs/auth-factors/architecture.md. It is distinct from the
// ceremony-time AuthFactors() accessor: the user-side surface models a
// 1-to-many relationship between Users and AuthFactors and exposes Add /
// List / Get / Remove / Rotate / Relabel / Login. Hardware verification
// (FIDO2 / PIV / mTLS) is performed by the caller; this RPC only resolves
// (Type, LookupKey) tuples to a User.
//
// Returns nil when the underlying transport does not implement the
// UserAuthFactorClient interface. Every transport this SDK ships —
// including embedded, which also implements the ceremony-time
// AuthFactorClient surface — satisfies it; a caller reaching nil here is
// therefore using a transport built outside this repository. Callers
// SHOULD nil-check the result and fall back appropriately.
func (c *Client) UserAuthFactors() transport.UserAuthFactorClient {
	if uac, ok := c.transport.(transport.UserAuthFactorClient); ok {
		return uac
	}
	return nil
}

// Tenants returns a TenantClient for multi-tenant operations and
// per-tenant barrier management.
func (c *Client) Tenants() transport.TenantClient {
	return capability[transport.TenantClient](c, "Tenants")
}

// VolumePools returns a VolumePoolClient for volume pool management
// (docs/volume-pools/api.md): list, inspect, create, update, delete a
// pool, and list a pool's assigned tenants. Replaces the removed
// in-process VolumePoolClient (decision D8); every transport implements
// this one.
func (c *Client) VolumePools() transport.VolumePoolClient {
	return capability[transport.VolumePoolClient](c, "VolumePools")
}

// WithTenant returns a KVClient that automatically prefixes all keys
// with the given tenant ID for multi-tenant isolation.
func (c *Client) WithTenant(tenantID string) (transport.KVClient, error) {
	if c.closed.Load() {
		return nil, &ClientClosedError{}
	}
	kv, err := transport.WithTenant(c.KV(), tenantID)
	if err != nil {
		// A nil *TenantKVClient in the interface result would compare
		// non-nil; return an untyped nil beside the error.
		return nil, err
	}
	return kv, nil
}

// DatabaseScoped returns a client whose data-plane operations target the named
// database within the authenticated tenant's keyspace. The returned client
// shares the underlying connection but carries its own immutable database
// scope, so scopes never leak across clients and no global mutable state is
// involved. Scoping to the default ("system") database or the empty string
// yields the receiver.
//
// A client is never handed the default database in place of the one it
// named: when the active transport cannot confine its data plane to the
// database -- it does not implement transport.DatabaseScoper, or it does but
// lacks what scoping needs (an embedded transport with no service registry)
// -- DatabaseScoped returns a *transport.DatabaseScopeUnsupportedError.
func (c *Client) DatabaseScoped(name string) (*Client, error) {
	if c.closed.Load() {
		return nil, &ClientClosedError{}
	}
	if transport.NormalizeDatabaseScope(name) == "" {
		return c, nil
	}
	scoper, ok := c.transport.(transport.DatabaseScoper)
	if !ok {
		return nil, &transport.DatabaseScopeUnsupportedError{Database: name, Reason: "the transport does not support per-database scoping"}
	}
	scoped, err := scoper.WithDatabase(name)
	if err != nil {
		return nil, err
	}
	return &Client{transport: scoped}, nil
}

// Permissions returns a PermissionClient exposing the read-only
// permission registry: List, Lookup and LookupScope. Every transport
// implements transport.PermissionProvider (embedded reads the registry, the
// network transports answer from the server's permission catalog), so the
// result is never nil on an open client.
func (c *Client) Permissions() transport.PermissionClient {
	if c.closed.Load() {
		return nil
	}
	return capability[transport.PermissionProvider](c, "Permissions").PermissionClient()
}

// Audit returns an AuditClient that can emit and query compliance-grade
// audit events. The transport must implement transport.AuditProvider and
// have an AuditLogger configured; otherwise the returned client is nil and
// callers should fall back appropriately.
func (c *Client) Audit() transport.AuditClient {
	if c.closed.Load() {
		return nil
	}
	if p, ok := c.transport.(transport.AuditProvider); ok {
		return p.AuditClient()
	}
	return nil
}

// RBAC returns an RBACClient that exposes the qrdb auth.Authorizer.
// Honours the Phase 0 system-tenant rule transitively — the underlying
// authorizer performs all gating.
func (c *Client) RBAC() transport.RBACClient {
	if c.closed.Load() {
		return nil
	}
	if p, ok := c.transport.(transport.RBACProvider); ok {
		return p.RBACClient()
	}
	return nil
}

// Factors returns a FactorClient for managing user authentication
// factors (FIDO2 / PIV / mTLS) and verifying signed challenges.
func (c *Client) Factors() transport.FactorClient {
	if c.closed.Load() {
		return nil
	}
	if p, ok := c.transport.(transport.FactorProvider); ok {
		return p.FactorClient()
	}
	return nil
}

// Login returns a LoginClient that wraps qrdb's login resolver and
// session issuer. BeginLogin / FinishLogin perform the challenge /
// signature exchange; ResolveIdentity validates an existing bearer.
func (c *Client) Login() transport.LoginClient {
	if c.closed.Load() {
		return nil
	}
	if p, ok := c.transport.(transport.LoginProvider); ok {
		return p.LoginClient()
	}
	return nil
}

// Sessions returns a SessionClient for resolving and revoking bearer
// tokens issued by Login.FinishLogin. Issuance lives on LoginClient;
// validation / invalidation lives here.
func (c *Client) Sessions() transport.SessionClient {
	if c.closed.Load() {
		return nil
	}
	if p, ok := c.transport.(transport.SessionProvider); ok {
		return p.SessionClient()
	}
	return nil
}

// Healthy returns true if the transport connection is healthy.
func (c *Client) Healthy(ctx context.Context) bool {
	if c.closed.Load() {
		return false
	}
	return c.transport.Healthy(ctx)
}

// Close shuts down the client and releases all resources held by the
// underlying transport. After Close returns, all operations will return
// ClientClosedError.
func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil // already closed
	}
	return c.transport.Close()
}
