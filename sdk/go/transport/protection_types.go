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

// ProtectionReport is how a tenant's store or a volume pool is protected, as
// the node that answered sees it: which barrier guards it, how that barrier's
// key is sealed and who can release it. It is computed from live state on
// every read, so it changes when the protection does. It carries no key
// material and no key fingerprint.
type ProtectionReport struct {
	// Tenant is the tenant whose store is described. Empty in the report of a
	// volume pool.
	Tenant string `json:"tenant,omitempty"`

	// VolumePool is the volume pool described. Empty in the report of a
	// tenant's store.
	VolumePool string `json:"volume_pool,omitempty"`

	// NodeID is the node that computed the report.
	NodeID string `json:"node_id"`

	// Barrier is the barrier that guards the subject. For a volume pool it is
	// what seals the pool's volume key, and it is empty when the pool's
	// volumes are not encrypted.
	Barrier BarrierProtection `json:"barrier"`

	// Encrypted is whether a volume pool's volumes are encrypted. Nil means
	// the report does not state it: the subject is a tenant's store, or the
	// pool's provider does not say whether its volumes can be locked.
	Encrypted *bool `json:"encrypted,omitempty"`

	// VolumeCipher names the cipher that encrypts a volume pool's volume on
	// the answering node. Empty while Encrypted is true means the cipher is
	// unknown.
	VolumeCipher string `json:"volume_cipher,omitempty"`

	// RaftLog is the protection of a tenant's Raft log. Nil means the report
	// does not state it, never that the log is plaintext.
	RaftLog *RaftLogProtection `json:"raft_log,omitempty"`

	// Credentials is the protection of a tenant's credential store. Nil means
	// the report does not state it.
	Credentials *CredentialProtection `json:"credentials,omitempty"`
}

// BarrierProtection is how a barrier's key is sealed.
type BarrierProtection struct {
	// Scope names the barrier: "node" for the node barrier, which guards the
	// store of every tenant without a barrier of its own, or
	// "tenant/<tenant>". Empty for a volume pool no barrier's key opens: its
	// volumes are not encrypted, or a key provider releases their key.
	Scope string `json:"scope"`

	// Strategy is the sealing strategy the barrier's key is sealed with.
	// Empty means the barrier is not initialized: it has no key yet.
	Strategy string `json:"strategy,omitempty"`

	// KeyRef is the owner's opaque reference to the key the barrier's key is
	// sealed under. Empty when the owner named none, and always for the node
	// barrier.
	KeyRef string `json:"key_ref,omitempty"`

	// Custody is who can release the barrier's key: "owner", "platform" or
	// "none". "owner" is the owner of the barrier in Scope: for the node
	// barrier the node's operator, not the tenant. Empty means the answering
	// node does not know.
	Custody string `json:"custody,omitempty"`

	// OpenedBy is what releases the key after a restart: "credential" (a
	// client supplies one), "provider" (a key provider releases it) or "node"
	// (the node opens it by itself). Empty means the report does not state it;
	// only a volume pool's report does.
	OpenedBy string `json:"opened_by,omitempty"`
}

// RaftLogProtection is how a Raft log is protected on disk.
type RaftLogProtection struct {
	// Encrypted is true when what the log writes is encrypted.
	Encrypted bool `json:"encrypted"`
}

// CredentialProtection is where a credential store keeps its values and who
// can read them.
type CredentialProtection struct {
	// Backend is the name the credential backend is registered under.
	Backend string `json:"backend"`

	// Provider is the product behind the backend.
	Provider string `json:"provider"`

	// Custody is the backend's custody class.
	Custody string `json:"custody"`
}
