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

// Package memberidentity is the Raft member identity as a plain value: its
// form, the specifications that name members by it, the refusals of an
// identity that contradicts another, and the members a shard has committed.
//
// It imports neither pkg/cluster nor the Raft engine, so the join ledger in
// pkg/clusterenroll, which every node compiles, works without either.
// pkg/cluster gives the same types and functions under its own names
// (cluster.MemberIdentityConflictError is ConflictError), and code that has
// pkg/cluster uses those.
package memberidentity

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
)

// prefix is the scheme tag go-quicraft puts in front of a node identity. It is
// part of the value: go-quicraft compares identities as opaque strings, so an
// identity without it never matches the one a peer presents.
const prefix = "spki:"

// hexLen is the length of the hex-encoded SHA-256 digest that follows prefix.
const hexLen = sha256.Size * 2

// FromPublicKeyInfo returns the member identity of the node that holds the
// private half of the key whose DER SubjectPublicKeyInfo is der: "spki:"
// followed by the hex SHA-256 of it.
func FromPublicKeyInfo(der []byte) string {
	sum := sha256.Sum256(der)
	return prefix + hex.EncodeToString(sum[:])
}

// Validate reports whether s has the form go-quicraft produces: "spki:"
// followed by 64 lower-case hex digits. A value of any other shape can never
// match what a peer presents, so it is refused with *FormatError rather than
// accepted and left to drop every message from the member it names.
func Validate(s string) error {
	digest, ok := strings.CutPrefix(s, prefix)
	if !ok || len(digest) != hexLen {
		return &FormatError{Identity: s}
	}
	for i := 0; i < len(digest); i++ {
		c := digest[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return &FormatError{Identity: s}
		}
	}
	return nil
}

// Parse parses "replicaID=identity" specifications into identities by replica
// ID. Blank specifications are skipped, so a trailing comma in a
// comma-separated value is harmless. Every identity must pass Validate,
// replica ID 0 is refused, and no replica may be named twice.
func Parse(specs []string) (map[uint64]string, error) {
	out := make(map[uint64]string, len(specs))
	for _, raw := range specs {
		spec := strings.TrimSpace(raw)
		if spec == "" {
			continue
		}
		idPart, identity, ok := strings.Cut(spec, "=")
		if !ok {
			return nil, &ParseError{Input: spec}
		}
		id, err := strconv.ParseUint(strings.TrimSpace(idPart), 10, 64)
		if err != nil || id == 0 {
			return nil, &ParseError{Input: spec}
		}
		identity = strings.TrimSpace(identity)
		if err := Validate(identity); err != nil {
			return nil, err
		}
		if _, dup := out[id]; dup {
			return nil, &ParseError{Input: spec}
		}
		out[id] = identity
	}
	return out, nil
}

// Membership is the part of a shard's committed membership that says who its
// members are. Its fields are those of the same name in go-quicraft's
// Membership.
type Membership struct {
	// Nodes, Observers and Witnesses are the current voters, observers and
	// witnesses: network addresses by replica ID.
	Nodes     map[uint64]string
	Observers map[uint64]string
	Witnesses map[uint64]string

	// Identities are the committed member identities by replica ID.
	Identities map[uint64]string

	// Removed are the replica IDs the shard has removed, and
	// RemovedIdentities the identities it had committed for them. The shard
	// admits neither again.
	Removed           map[uint64]struct{}
	RemovedIdentities map[uint64]string
}
