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
	"time"
)

// Compile-time interface check.
var _ SealingStrategy = (*ShamirStrategy)(nil)

// ShamirStrategy is the Shamir M-of-N sealing strategy. The root key is
// wrapped under a random unseal key, and the unseal key — never the root key —
// is split into N shares (threshold M), one sealed into an envelope to each
// enrolled share holder. Shares are never persisted server-side in plaintext.
// Unsealing requires M authenticated holders to submit their shares to the
// in-memory quorum (StorageBarrier.SubmitHolderShare with OpUnseal); there is
// no disk auto-unseal path.
//
// Domain ownership: this custody concern lives in go-qrdb (the database
// server), not the go-quicraft consensus engine. go-quicraft owns only the L1
// encryptor (EpochBarrier), the dependency-free None/Software primitives, and
// the SealingStrategy/ShareSplitter/ShareAccumulator interfaces this type
// satisfies. The Shamir GF(256) math is go-quicraft/pkg/crypto/shamir.
//
// The split and the wrapped-root-key blob are produced by
// StorageBarrier.InitializeShamir and by a completed rekey quorum; this
// strategy's SealRootKey only produces the (key-material-free) SealedRootKey
// envelope. There is no share-storage surface: shares are never written to or
// read from any backend.
type ShamirStrategy struct {
	threshold int
	total     int
}

// NewShamirStrategy creates a ShamirStrategy for threshold-of-total shares.
func NewShamirStrategy(threshold, total int) (*ShamirStrategy, error) {
	if threshold < 2 || threshold > total {
		return nil, ErrShamirThresholdInvalid
	}
	return &ShamirStrategy{
		threshold: threshold,
		total:     total,
	}, nil
}

// ID returns the strategy identifier for Shamir secret sharing.
func (s *ShamirStrategy) ID() StrategyID { return StrategyShamir }

// Available reports whether this strategy can be used. Always true (no hardware).
func (s *ShamirStrategy) Available() bool { return true }

// HardwareBacked returns false: Shamir is a software-only protection mechanism.
func (s *ShamirStrategy) HardwareBacked() bool { return false }

// Close is a no-op for the Shamir strategy.
func (s *ShamirStrategy) Close() error { return nil }

// SealRootKey returns the (key-material-free) SealedRootKey envelope recording
// the Shamir threshold/total. It does NOT split or persist any key: the
// StorageBarrier splits the unseal key in memory and seals each share to its
// holder.
func (s *ShamirStrategy) SealRootKey(_ context.Context, _ []byte, _ Credentials) (*SealedRootKey, error) {
	return &SealedRootKey{
		Version:         1,
		Strategy:        StrategyShamir,
		ShamirThreshold: s.threshold,
		ShamirTotal:     s.total,
		CreatedAt:       time.Now(),
	}, nil
}

// UnsealRootKey always fails closed: a Shamir barrier cannot be unsealed from
// a credential, only by a quorum of authenticated share holders through
// StorageBarrier.SubmitHolderShare. This guarantees there is no disk
// auto-unseal and no unauthenticated share path.
func (s *ShamirStrategy) UnsealRootKey(_ context.Context, _ *SealedRootKey, _ Credentials) ([]byte, error) {
	return nil, ErrShamirUnsealRequiresQuorum
}

// BarrierEncryptor returns (nil, nil): the Shamir strategy uses the
// EpochBarrier's epoch-based HKDF DEKs. The root key, unwrapped with the
// unseal key the holders' shares reconstruct, is fed to the EpochBarrier for
// DEK derivation.
func (s *ShamirStrategy) BarrierEncryptor(_ context.Context, _ []byte) (SymmetricEncrypter, error) {
	return nil, nil
}

// Threshold returns the minimum number of shares required for reconstruction.
func (s *ShamirStrategy) Threshold() int { return s.threshold }

// TotalShares returns the total number of shares generated at init/rekey.
func (s *ShamirStrategy) TotalShares() int { return s.total }
