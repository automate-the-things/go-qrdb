// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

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
