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

package mcp

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestMapIndexAbsent_ToolNotFoundIsIndexNotFound pins that the server's
// not-found tool error on an index query or scan reaches the caller as the
// typed IndexNotFoundError, naming the index the caller asked for.
func TestMapIndexAbsent_ToolNotFoundIsIndexNotFound(t *testing.T) {
	err := mapIndexAbsent("by_email", &transport.KeyNotFoundError{Key: "service: index not found: by_email"})
	var inf *transport.IndexNotFoundError
	if !errors.As(err, &inf) {
		t.Fatalf("expected *transport.IndexNotFoundError, got %T: %v", err, err)
	}
	if inf.Name != "by_email" {
		t.Fatalf("Name = %q, want %q", inf.Name, "by_email")
	}
}

// TestMapIndexAbsent_OtherErrorsPassThrough pins that only a not-found is
// rewritten.
func TestMapIndexAbsent_OtherErrorsPassThrough(t *testing.T) {
	other := &transport.RequestError{Method: "IndexQuery", Err: errors.New("boom")}
	if got := mapIndexAbsent("by_email", other); got != other {
		t.Fatalf("mapIndexAbsent changed an unrelated error: %v", got)
	}
	if got := mapIndexAbsent("by_email", nil); got != nil {
		t.Fatalf("mapIndexAbsent(nil) = %v, want nil", got)
	}
}
