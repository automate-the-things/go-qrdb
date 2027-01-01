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

// ShamirInitParams carries the threshold, total-share count and sealed-share
// count of a Shamir initialization or rekey. It carries no share material:
// shares reach their holders only as envelopes sealed by the
// CeremonyDistributor.
type ShamirInitParams struct {
	// Threshold is the minimum number of shares required to reconstruct the
	// secret (M in M-of-N).
	Threshold int `json:"threshold"`

	// TotalShares is the total number of shares produced (N in M-of-N).
	TotalShares int `json:"total_shares"`

	// ShareCount is the number of share envelopes the distributor sealed,
	// one per holder in the roster. A distribution never seals fewer shares
	// than TotalShares: a holder count that differs from the requested total
	// is refused with HolderCountMismatchError.
	ShareCount int `json:"share_count"`

	// UnsealKeyCheck is the check value of the unseal key the shares
	// reconstruct (UnsealKeyCheck). The owner signs it into the barrier's
	// init statement, and every other serving node checks its first quorum
	// against it (ArmShamir). Empty for the recovery domain.
	UnsealKeyCheck []byte `json:"unseal_key_check,omitempty"`

	// Roster is the encoded holder roster the shares were split to; its
	// SHA-256 is the init statement's roster hash. Empty for the recovery
	// domain.
	Roster []byte `json:"roster,omitempty"`
}
