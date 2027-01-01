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

package quic

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
)

// TestWithDatabasePropagatesScope verifies that a database-scoped QUIC
// transport carries the database name on the data-plane request frame.
func TestWithDatabasePropagatesScope(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("kv.Put", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})

	scoped, ok := tr.withDatabase("db2"), true
	if !ok {
		t.Fatal("WithDatabase did not return a *Transport")
	}

	if err := scoped.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	last := srv.LastRequest("kv.Put")
	if last == nil {
		t.Fatal("server did not record a kv.Put request")
	}
	if last.Database != "db2" {
		t.Errorf("frame database = %q, want %q", last.Database, "db2")
	}
}

// TestWithDatabaseSystemIsUnscoped verifies that scoping to the default
// "system" database (or the empty string) sends no database on the wire,
// matching the unscoped behavior.
func TestWithDatabaseSystemIsUnscoped(t *testing.T) {
	cases := []struct {
		name     string
		database string
	}{
		{"explicit system", "system"},
		{"empty string", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, tr := startE2EServer(t)
			srv.SetResponder("kv.Put", func(_ []byte) (uint16, []byte) {
				return wire.StatusOK, nil
			})

			scoped, ok := tr.withDatabase(tc.database), true
			if !ok {
				t.Fatal("WithDatabase did not return a *Transport")
			}
			if err := scoped.Put(context.Background(), "k", []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}

			last := srv.LastRequest("kv.Put")
			if last == nil {
				t.Fatal("server did not record a kv.Put request")
			}
			if last.Database != "" {
				t.Errorf("frame database = %q, want empty", last.Database)
			}
		})
	}
}

// TestUnscopedTransportSendsNoDatabase verifies the parent (unscoped)
// transport sends an empty database field.
func TestUnscopedTransportSendsNoDatabase(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("kv.Get", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})

	if _, err := tr.Get(context.Background(), "k"); err != nil {
		t.Fatalf("Get: %v", err)
	}

	last := srv.LastRequest("kv.Get")
	if last == nil {
		t.Fatal("server did not record a kv.Get request")
	}
	if last.Database != "" {
		t.Errorf("frame database = %q, want empty", last.Database)
	}
}
