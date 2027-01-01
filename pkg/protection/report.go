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

// Package protection reports how a tenant store is protected, as data: which
// barrier guards it, how that barrier's key is sealed and who can release it.
// A report is computed from live state on every read and stored nowhere, so it
// changes when the protection does. It carries no key material.
package protection

import (
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// Report is how one subject is protected, as the node that answered sees it.
type Report struct {
	// Subject is what the report describes.
	Subject Subject `json:"subject"`

	// NodeID is the node that computed the report.
	NodeID string `json:"node_id"`

	// Barrier is the barrier that guards the subject.
	// For a volume pool it is what seals the pool's volume key, and it is
	// empty when the pool's volumes are not encrypted.
	Barrier BarrierProtection `json:"barrier"`

	// Encrypted is whether a volume pool's volumes are encrypted. Nil means
	// the report does not state it: the subject is a tenant's store, or the
	// pool's provider does not say whether its volumes can be locked.
	Encrypted *bool `json:"encrypted,omitempty"`

	// VolumeCipher names the cipher that encrypts a volume pool's volume on
	// this node, as the pool's provider reports it. Empty while Encrypted is
	// true means the cipher is unknown.
	VolumeCipher string `json:"volume_cipher,omitempty"`

	// RaftLog is the protection of the subject's Raft log. Nil means the
	// report does not state it, never that the log is plaintext.
	RaftLog *RaftLogProtection `json:"raft_log,omitempty"`

	// Credentials is the protection of the subject's credential store. Nil
	// means the report does not state it.
	Credentials *CredentialProtection `json:"credentials,omitempty"`
}

// Subject names what a report describes: a tenant's store or a volume pool.
// Exactly one field is set.
type Subject struct {
	// Tenant is the tenant whose store is described.
	Tenant string `json:"tenant,omitempty"`

	// VolumePool is the volume pool described.
	VolumePool string `json:"volume_pool,omitempty"`
}

// BarrierProtection is how a barrier's key is sealed.
type BarrierProtection struct {
	// Scope names the barrier: "node" for the node barrier, which guards the
	// store of every tenant without a barrier of its own, or
	// "tenant/<tenant>". Empty for a volume pool no barrier's key opens: its
	// volumes are not encrypted, or a key provider releases their key.
	Scope clusterseal.Barrier `json:"scope"`

	// Strategy is the sealing strategy the barrier's key is sealed with.
	// Empty means the barrier is not initialized: it has no key yet.
	Strategy seal.StrategyID `json:"strategy,omitempty"`

	// KeyRef is the owner's opaque reference to the key the barrier's key is
	// sealed under, from the barrier's verified init statement. Empty when
	// the owner named none. It is always empty for the node barrier, whose
	// strategy is chosen by name.
	KeyRef string `json:"key_ref,omitempty"`

	// Custody is who can release the barrier's key: "owner", "platform" or
	// "none" (seal.Custody). "owner" is the owner of the barrier in Scope: for
	// the node barrier the node's operator, not the tenant. Empty means this node does not know: the barrier
	// is not initialized, or its owner named a key reference and no provider
	// has released that key to this node since it started.
	Custody string `json:"custody,omitempty"`

	// OpenedBy is what releases the key after a restart: "credential" (a
	// client supplies one), "provider" (a key provider releases it) or "node"
	// (the node opens it by itself). Empty means the report does not state it;
	// only a volume pool's report does.
	OpenedBy string `json:"opened_by,omitempty"`

	// Cipher is what the barrier encrypts new values with. Nil under the
	// strategy "none", which encrypts nothing; under any other strategy nil
	// means the report does not state it, never that values are plaintext.
	Cipher *Algorithm `json:"cipher,omitempty"`

	// KeyDerivation derives the cipher's key from the barrier's root key. Nil
	// when Cipher is.
	KeyDerivation *Algorithm `json:"key_derivation,omitempty"`

	// SealAlgorithms are what the sealing strategy seals the barrier's root
	// key with, in the order they are applied when the barrier opens. Under
	// the strategy "system-barrier" they are the node barrier's. Empty under
	// any strategy but "none" means the report does not state them: the
	// barrier has no key yet, this node cannot read its sealed key, or a device
	// or key service seals it. The costs of a passphrase derivation are stated
	// only while the barrier is open under its passphrase, which proves them.
	// A recovery does not, and leaves the root key sealed as it was. Under the
	// strategy "shamir" they start with the suites the current distribution's
	// share envelopes are sealed with, each once and ordered by name; those are
	// left out while the barrier is sealed, and when it does not hold the
	// enrolment record of every holder of a share.
	SealAlgorithms []Algorithm `json:"seal_algorithms,omitempty"`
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
	Custody credentials.CustodyClass `json:"custody"`
}
