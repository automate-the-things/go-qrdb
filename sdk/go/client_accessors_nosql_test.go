//go:build !qrdb_sql

// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-or-later

package sdk_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Without the qrdb_sql build tag the embedded transport does not implement
// transport.SQLProvider, so Client.SQL returns the unsupported client whose
// Query refuses with a *transport.NotImplementedError.
func TestClient_SQL_WithoutTheTagIsUnsupported(t *testing.T) {
	c, tr := newEmbeddedClient(t)

	got := c.SQL()
	if got == nil {
		t.Fatal("SQL = nil, want the unsupported SQL client")
	}
	if any(got) == any(tr) {
		t.Fatalf("SQL = %T, want the unsupported SQL client without the qrdb_sql tag", got)
	}
	_, err := got.Query(context.Background(), "db", "SELECT 1")
	var nie *transport.NotImplementedError
	if !errors.As(err, &nie) || nie.Method != "SQL" {
		t.Fatalf("Query error = %T (%v), want *transport.NotImplementedError{Method: SQL}", err, err)
	}
}
