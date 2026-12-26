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

package audit

import "context"

// verifyChainFile verifies one file of a rotation set on its own, reporting
// *ChainBrokenError at the first record that does not follow its predecessor.
//
// It says nothing about where the file sits in the set -- that is
// verifyChainSetAt's question. Production verifies whole sets; the tests use this
// to assert on a single file.
func verifyChainFile(ctx context.Context, dir *trailDir, path string) error {
	_, err := verifyChainSegment(ctx, dir, path)
	return err
}
