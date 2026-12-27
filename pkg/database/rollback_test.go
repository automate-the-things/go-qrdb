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

package database

import (
	"context"
	"testing"
	"time"
)

type rollbackCtxKey struct{}

// The rollback context outlives the request's cancellation, keeps its
// values, and is still bounded.
func TestDropRollbackContext(t *testing.T) {
	parent, cancel := context.WithCancel(context.WithValue(context.Background(), rollbackCtxKey{}, "v"))
	cancel()

	ctx, done := DropRollbackContext(parent)
	defer done()

	if err := ctx.Err(); err != nil {
		t.Fatalf("the rollback context inherited the request's cancellation: %v", err)
	}
	if ctx.Value(rollbackCtxKey{}) != "v" {
		t.Fatal("the rollback context lost the request's values")
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > DropRollbackTimeout {
		t.Fatalf("deadline = (%v, %v), want one within DropRollbackTimeout", deadline, ok)
	}
	done()
	if ctx.Err() == nil {
		t.Fatal("cancelling the rollback context must end it")
	}
}
