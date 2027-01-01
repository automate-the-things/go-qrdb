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
	Barrier BarrierProtection `json:"barrier"`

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
	// "tenant/<tenant>".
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
