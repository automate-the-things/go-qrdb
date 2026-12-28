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

package keydelivery

// AlgorithmClass says what a public-key algorithm's security rests on.
type AlgorithmClass string

const (
	// ClassClassical is an algorithm a quantum computer breaks.
	ClassClassical AlgorithmClass = "classical"

	// ClassHybrid combines a classical and a post-quantum algorithm and holds
	// while either does.
	ClassHybrid AlgorithmClass = "hybrid"

	// ClassPostQuantum is an algorithm designed to resist a quantum computer.
	ClassPostQuantum AlgorithmClass = "post-quantum"

	// ClassNone is the class of an algorithm that uses no public key: a
	// cipher, a key derivation, a secret split. Classes divide public-key
	// algorithms only, so it states no weakness.
	ClassNone AlgorithmClass = "none"
)
