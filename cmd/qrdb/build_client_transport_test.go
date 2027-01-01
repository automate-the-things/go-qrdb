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

//go:build qrdb_embedded && !integration

package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// TestBuildClient_UnknownTransport verifies that an unsupported transport
// type returns a TransportError.
func TestBuildClient_UnknownTransport(t *testing.T) {
	ctx := context.Background()
	_, err := buildClient(ctx, "badtransport", "localhost:1234", "", "", "", "", 0)
	if err == nil {
		t.Fatal("expected error for unknown transport type")
	}
	var te *TransportError
	if !errors.As(err, &te) {
		t.Fatalf("expected TransportError, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "badtransport") {
		t.Fatalf("expected error to name the transport, got: %q", err.Error())
	}
}
