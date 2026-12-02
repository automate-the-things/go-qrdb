//go:build qrdb_sql

// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-or-later

package sdk_test

import "testing"

func TestClient_SQL_ReturnsTheTransport(t *testing.T) {
	c, tr := newEmbeddedClient(t)

	if got := c.SQL(); any(got) != any(tr) {
		t.Fatalf("SQL = %T, want the embedded transport", got)
	}
}
