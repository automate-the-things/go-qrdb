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

// Package epochheader reads the key epoch in front of a barrier ciphertext. It
// is a package of its own so that pkg/seal and pkg/seal/encfs share one parser
// without encfs importing pkg/seal, whose tests import encfs.
package epochheader

import "encoding/binary"

// size is the big-endian key epoch that opens every ciphertext an EpochBarrier
// writes.
const size = 8

// Epoch reads the key epoch a barrier ciphertext was sealed under, without the
// key. It returns false for a value too short to carry one.
func Epoch(ciphertext []byte) (uint64, bool) {
	if len(ciphertext) < size {
		return 0, false
	}
	return binary.BigEndian.Uint64(ciphertext), true
}
