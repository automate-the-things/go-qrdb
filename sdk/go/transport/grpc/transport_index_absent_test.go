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

package grpc

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestMapIndexAbsent_NotFoundIsIndexNotFound pins that the server's NotFound
// on an index query or scan reaches the caller as the typed
// IndexNotFoundError, naming the index the caller asked for.
func TestMapIndexAbsent_NotFoundIsIndexNotFound(t *testing.T) {
	err := mapIndexAbsent("IndexQuery", "by_email",
		status.Error(codes.NotFound, "service: index not found: by_email"))
	var inf *transport.IndexNotFoundError
	if !errors.As(err, &inf) {
		t.Fatalf("expected *transport.IndexNotFoundError, got %T: %v", err, err)
	}
	if inf.Name != "by_email" {
		t.Fatalf("Name = %q, want %q", inf.Name, "by_email")
	}
}

// TestMapIndexAbsent_OtherCodesTakeTheGenericMapping pins that only NotFound
// is rewritten: an internal fault is not reported as a missing index.
func TestMapIndexAbsent_OtherCodesTakeTheGenericMapping(t *testing.T) {
	err := mapIndexAbsent("IndexScan", "by_email", status.Error(codes.Internal, "boom"))
	var inf *transport.IndexNotFoundError
	if errors.As(err, &inf) {
		t.Fatalf("an internal fault must not map to IndexNotFoundError: %v", err)
	}
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
}
