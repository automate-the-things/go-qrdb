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

// Package nodeintro is the node-to-node service a node that is not yet a
// member speaks with the members of a cluster. It has two requests, both over
// mutual TLS under the cluster's certificate authority:
//
//   - GET /v1/cluster/formation asks a node whether it is in a cluster. The
//     answer is information for the asker and admits nobody.
//   - POST /v1/cluster/introduction is a waiting node introducing itself, with
//     its replica number, address, features and release. The member compares
//     the identity of the certificate on the connection with the join ledger
//     and, when they agree, publishes the feature advertisement member add
//     needs. The node repeats it for as long as it waits.
//
// Neither request changes a membership or the join ledger, and neither answer
// names a member's identity: a node learns whom to accept when it enrols, or
// from its configuration.
package nodeintro

import (
	"slices"
	"strings"
)

const (
	// FormationPath is the path of the question whether a node is in a
	// cluster.
	FormationPath = "/v1/cluster/formation"
	// IntroductionPath is the path a waiting node introduces itself on.
	IntroductionPath = "/v1/cluster/introduction"

	// ProtocolV1 is the first wire version of the service: JSON over HTTP on
	// the REST listener.
	ProtocolV1 = "qrdb-node/1"

	// HeaderWireVersions is the request header a caller names the wire
	// versions it speaks in, comma-separated, current first. A request that
	// names none of Protocols is refused before its body is read.
	HeaderWireVersions = "X-Qrdb-Node-Wire"

	// channel names the service in a release refusal.
	channel = "cluster-introduction"

	// maxBodyBytes bounds a request and an answer.
	maxBodyBytes = 64 << 10
)

// Protocols lists the wire versions this build speaks, current first. Callers
// must not modify it.
var Protocols = []string{ProtocolV1}

// headerValue is the HeaderWireVersions value this build sends.
func headerValue() string { return strings.Join(Protocols, ", ") }

// speaks reports whether a HeaderWireVersions value names one of Protocols.
func speaks(value string) bool {
	for p := range strings.SplitSeq(value, ",") {
		if slices.Contains(Protocols, strings.TrimSpace(p)) {
			return true
		}
	}
	return false
}

// Introduction is what a waiting node says of itself. None of it is taken as
// proof of who the node is: that is the certificate on the connection.
type Introduction struct {
	// ReplicaID is the node's replica number in the system shard.
	ReplicaID uint64 `json:"replica_id"`
	// Address is the node's Raft address.
	Address string `json:"address"`
	// Features are the cluster features its binary supports.
	Features []string `json:"features,omitempty"`
	// ReleaseVersion is the release of its binary.
	ReleaseVersion string `json:"release_version"`
}

// IntroductionAnswer is a member's answer to an introduction it accepted.
type IntroductionAnswer struct {
	// Member reports that the node is a member already, so that nothing was
	// published for it.
	Member bool `json:"member"`
}

// FormationAnswer is a node's answer to the question whether it is in a
// cluster.
type FormationAnswer struct {
	// InCluster reports whether the node is a member of a cluster.
	InCluster bool `json:"in_cluster"`
	// ReleaseVersion is the release of the node that answered.
	ReleaseVersion string `json:"release_version"`
}

// refusal is the body of every refusal. Protocols is set when no wire version
// is shared.
type refusal struct {
	Error          string   `json:"error"`
	ReleaseVersion string   `json:"release_version,omitempty"`
	Protocols      []string `json:"protocols,omitempty"`
}
