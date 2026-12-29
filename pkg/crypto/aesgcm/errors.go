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

package aesgcm

import "strconv"

// InvalidKeyLengthError is returned when the provided key is not the expected size.
type InvalidKeyLengthError struct {
	Expected int
	Actual   int
}

func (e *InvalidKeyLengthError) Error() string {
	return "aesgcm: invalid key length: expected " +
		strconv.Itoa(e.Expected) + ", got " + strconv.Itoa(e.Actual)
}

// CipherError is returned when an AES or GCM operation fails.
type CipherError struct {
	Op  string
	Err error
}

func (e *CipherError) Error() string {
	return "aesgcm " + e.Op + ": " + e.Err.Error()
}

func (e *CipherError) Unwrap() error { return e.Err }

// DecryptionError is returned when GCM authentication or decryption fails.
type DecryptionError struct {
	Err error
}

func (e *DecryptionError) Error() string {
	return "aesgcm decryption failed: " + e.Err.Error()
}

func (e *DecryptionError) Unwrap() error { return e.Err }

// DataTooShortError is returned when the ciphertext is shorter than the nonce.
type DataTooShortError struct {
	MinSize    int
	ActualSize int
}

func (e *DataTooShortError) Error() string {
	return "data too short: minimum " +
		strconv.Itoa(e.MinSize) + " bytes, got " + strconv.Itoa(e.ActualSize)
}
