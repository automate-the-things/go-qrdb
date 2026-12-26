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

import "github.com/jeremyhahn/go-quicraft/pkg/crypto/shamir"

// ---------------------------------------------------------------------------
// Shamir secret sharing types
// ---------------------------------------------------------------------------

// ShamirProtectedShare represents a single piece of a secret split using
// Shamir's Secret Sharing scheme, its value held in protected memory.
type ShamirProtectedShare = shamir.ProtectedShare

// ---------------------------------------------------------------------------
// Shamir error types
// ---------------------------------------------------------------------------

// ShamirSplitError is returned when splitting a secret fails.
type ShamirSplitError = shamir.SplitError

// ShamirCombineError is returned when combining shares fails.
type ShamirCombineError = shamir.CombineError

// ShamirValidationError is returned when share validation fails.
type ShamirValidationError = shamir.ValidationError

// ---------------------------------------------------------------------------
// Shamir functions
// ---------------------------------------------------------------------------

// ShamirVerifyShare checks if a share is valid and consistent with other
// shares.
var ShamirVerifyShare = shamir.VerifyShare
