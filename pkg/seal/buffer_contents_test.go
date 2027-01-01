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

import "github.com/jeremyhahn/go-qrdb/pkg/secure"

// bufferContents returns a heap copy of b's bytes for a test assertion, or
// nil when b is nil, destroyed or empty. It carries no build constraint so
// that it is a superset of every caller's.
func bufferContents(b *secure.Buffer) []byte {
	out, err := secure.CopyOut(b)
	if err != nil {
		return nil
	}
	return out
}
