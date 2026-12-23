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

package seed

import "fmt"

// NoVerifierError refuses a seed presented with no Verifier supplied.
type NoVerifierError struct{}

func (*NoVerifierError) Error() string {
	return "firstboot seed: refused, no seed verifier is configured"
}

// MalformedSeedError refuses an envelope or payload that does not decode.
type MalformedSeedError struct{ Reason string }

func (e *MalformedSeedError) Error() string {
	return "firstboot seed: malformed: " + e.Reason
}

// SchemeRefusedError refuses a seed whose signature scheme is outside the
// node's Policy.
type SchemeRefusedError struct{ Scheme string }

func (e *SchemeRefusedError) Error() string {
	return fmt.Sprintf("firstboot seed: signature scheme %q is outside this node's policy", e.Scheme)
}

// VerificationError refuses a seed whose signature the Verifier rejected.
type VerificationError struct {
	Scheme string
	Cause  error
}

func (e *VerificationError) Error() string {
	return fmt.Sprintf("firstboot seed: signature (%s) failed verification: %v", e.Scheme, e.Cause)
}

func (e *VerificationError) Unwrap() error { return e.Cause }

// PrivateKeyError refuses a seed that carries private key material.
type PrivateKeyError struct{ Where string }

func (e *PrivateKeyError) Error() string {
	return "firstboot seed: refused, the seed carries a private key (" + e.Where + ")"
}

// InvalidSeedError refuses a verified seed whose content is not applicable.
type InvalidSeedError struct{ Reason string }

func (e *InvalidSeedError) Error() string {
	return "firstboot seed: invalid: " + e.Reason
}

// UnverifiedSeedError refuses Apply of a Seed that Open did not return.
type UnverifiedSeedError struct{}

func (*UnverifiedSeedError) Error() string {
	return "firstboot seed: refused, the seed was not opened through a verifier"
}

// SeedMismatchError refuses a seed that differs from the one the cluster
// applied (or is applying).
type SeedMismatchError struct {
	Applied   string
	Presented string
}

func (e *SeedMismatchError) Error() string {
	return fmt.Sprintf("firstboot seed: cluster is initialised with seed %s; refused seed %s", e.Applied, e.Presented)
}

// SeedInProgressError reports that another claimant holds the cluster-wide
// seed claim and is still applying the same seed.
type SeedInProgressError struct {
	Digest string
	Holder string
}

func (e *SeedInProgressError) Error() string {
	return fmt.Sprintf("firstboot seed: seed %s is being applied by %s", e.Digest, e.Holder)
}

// ClaimLostError reports that the cluster-wide seed claim changed under a
// running Apply: another claimant took it over (TakeOverFrom). The run stops
// at once and writes or removes nothing more; the new holder carries on from
// the claim's journal.
type ClaimLostError struct {
	Digest string
	Holder string
}

func (e *ClaimLostError) Error() string {
	return fmt.Sprintf("firstboot seed: %s lost the claim on seed %s to another claimant", e.Holder, e.Digest)
}

// ClusterInitialisedError refuses a seed presented to a cluster that was
// initialised without one: it holds no seed claim but already serves the
// named tenants. Nothing is left written.
type ClusterInitialisedError struct {
	Tenants []string
}

func (e *ClusterInitialisedError) Error() string {
	return fmt.Sprintf("firstboot seed: the cluster was initialised without a seed and already has tenants %v", e.Tenants)
}

// ApplyError reports a failed apply. RolledBack is true when every item the
// run created was removed and the claim released, so nothing of the seed
// remains; false leaves the claim held, and a retry with the same seed by
// the same claimant resumes and converges.
type ApplyError struct {
	Step       string
	Cause      error
	RolledBack bool
	// RollbackErr is the first rollback failure when RolledBack is false.
	RollbackErr error
}

func (e *ApplyError) Error() string {
	if e.RolledBack {
		return fmt.Sprintf("firstboot seed: %s: %v (rolled back)", e.Step, e.Cause)
	}
	return fmt.Sprintf("firstboot seed: %s: %v (rollback incomplete: %v)", e.Step, e.Cause, e.RollbackErr)
}

func (e *ApplyError) Unwrap() error { return e.Cause }

// LedgerError reports a failure of the cluster-wide seed ledger.
type LedgerError struct {
	Op    string
	Cause error
}

func (e *LedgerError) Error() string {
	return fmt.Sprintf("firstboot seed: ledger %s: %v", e.Op, e.Cause)
}

func (e *LedgerError) Unwrap() error { return e.Cause }
