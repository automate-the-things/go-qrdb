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

package sealedctx

import (
	"context"
	"testing"
)

func TestAnonymous(t *testing.T) {
	ctx := context.Background()
	if Anonymous(ctx) {
		t.Error("an unmarked context reads as anonymous")
	}
	marked := WithAnonymous(ctx)
	if !Anonymous(marked) {
		t.Error("a marked context does not read as anonymous")
	}
	child, cancel := context.WithCancel(marked)
	defer cancel()
	if !Anonymous(child) {
		t.Error("a context derived from a marked one lost the mark")
	}
}
