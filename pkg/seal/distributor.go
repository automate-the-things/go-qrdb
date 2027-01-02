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

package seal

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// CeremonyDistributor seals a domain key's Shamir shares to that domain's
// share holders. pkg/seal defines the interface (consumer side); pkg/ceremony
// provides the implementations. It is the only way shares leave the barrier:
// no API accepts share bytes as input to a distribution.
//
// A distribution is three calls, in this order, and the barrier makes them:
//
//  1. PrepareRoster snapshots the active holders into a roster. It has no
//     side effects, so the barrier may also call it to validate a rekey
//     before a quorum is gathered.
//  2. Distribute splits the key and seals one share to each roster holder,
//     into a STAGED set: the previous distribution's shares stay the ones
//     held and claimable.
//  3. Committed tells the distributor the wrapped key and its roster are
//     durable. It swaps the staged set in -- only now are the previous
//     shares destroyed -- then records the new share indexes and drops
//     removed holders.
//
// If anything fails between 2 and 3 the previously persisted blob, and with
// it the previous share set and every unclaimed share of it, stays in force;
// the staged set is discarded by the next Distribute. A holder removed by a
// durable blob whose Committed failed must still never be dealt a share
// again: PrepareRoster excludes a holder that took part in an earlier
// distribution and is absent from the roster in force.
type CeremonyDistributor interface {
	// PrepareRoster returns a roster of every active holder of the domain
	// except those named in exclude, with share indexes 1..N assigned, the
	// given policy and threshold. It returns an error when the holder set
	// cannot carry the threshold.
	PrepareRoster(ctx context.Context, domain QuorumDomain, threshold int, policy FactorPolicy, exclude []string) (*HolderRoster, error)

	// Distribute splits secret into roster.Total shares with roster.Threshold
	// and seals the share with index i to the roster holder whose ShareIndex
	// is i, binding rosterDigest into each sealed share, into a staged set
	// that Committed for this roster swaps in. secret is the domain key in
	// protected memory, owned by the caller: Distribute borrows it
	// (WithBytes) only to split it, and neither retains nor destroys it. It
	// returns the number of shares sealed.
	Distribute(ctx context.Context, secret *secure.Buffer, roster *HolderRoster, rosterDigest []byte) (int, error)

	// Committed records that roster is now the domain's durable roster and
	// that the holders in removed are no longer holders. It first swaps in
	// the shares Distribute staged for roster (matched by its Distribution),
	// so they are claimable from the moment the blob they belong to is.
	Committed(ctx context.Context, roster *HolderRoster, removed []string) error
}

// HolderVerifier authenticates the holder behind a share submission. pkg/seal
// defines it and counts no share without it; pkg/ceremony implements it over
// the holder's enrolled authentication factors. It must work while the
// barrier is sealed, so it may rely on nothing but the roster it is handed
// and state it holds in memory.
type HolderVerifier interface {
	// AdmitSubmission decides whether a share submission to domain may be
	// examined at all. It runs before anything in the submission is looked
	// at -- the holder's name, the proof, the round -- and its refusal is
	// returned to the caller unchanged, so a throttled caller learns nothing
	// about the roster. pkg/ceremony throttles here per caller, with the
	// policy its quorum-challenge requests have.
	AdmitSubmission(ctx context.Context, domain QuorumDomain) error

	// VerifyHolder checks proof authenticates holder for op in domain against
	// the roster whose digest is rosterDigest. The challenge the proof answers
	// must have been issued for exactly that (domain, op, holder, digest)
	// and is consumed by the call, successful or not.
	VerifyHolder(ctx context.Context, domain QuorumDomain, op QuorumOp, holder string, roster *HolderRoster, rosterDigest []byte, proof HolderProof) error
}

// HolderProof is the authentication material that accompanies a share.
type HolderProof struct {
	// ChallengeID names the challenge the proof answers.
	ChallengeID string

	// Factor names the factor that produced Response. Empty selects the
	// holder's designated factor.
	Factor string

	// Response is the factor response (a signature or an assertion).
	Response []byte

	// ResponseMetadata carries the factor's response attributes.
	ResponseMetadata map[string]string

	// PeerCertThumbprint is the thumbprint of the client certificate the
	// caller presented on a verified TLS session, set by the transport from
	// the connection and never from the request body. Empty when the
	// transport carried no verified client certificate.
	PeerCertThumbprint string
}
