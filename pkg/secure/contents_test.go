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

package secure

// contents returns a heap copy of b's bytes for a test assertion, or nil when
// b is nil, destroyed or empty. It carries no build constraint because every
// test file in this package calls it.
func contents(b *Buffer) []byte {
	out, err := CopyOut(b)
	if err != nil {
		return nil
	}
	return out
}
