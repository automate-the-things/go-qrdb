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

package lease

import "testing"

// nopWriter accepts every lease-table write and keeps none. It is for tests
// about the Lessor's in-memory behaviour; tests about the table itself use a
// real storage so what was written can be read back.
type nopWriter struct{}

var _ Writer = nopWriter{}

func (nopWriter) Set(_, _ []byte) error { return nil }
func (nopWriter) Delete(_ []byte) error { return nil }

// mustBind binds key to leaseID, failing the test on error.
func mustBind(t *testing.T, lr *Lessor, leaseID int64, key []byte) {
	t.Helper()
	if err := lr.Bind(nopWriter{}, key, leaseID); err != nil {
		t.Fatalf("Bind(%q, %d): %v", key, leaseID, err)
	}
}

// mustUnbind releases key from its lease, failing the test on error.
func mustUnbind(t *testing.T, lr *Lessor, key []byte) {
	t.Helper()
	if err := lr.Unbind(nopWriter{}, key); err != nil {
		t.Fatalf("Unbind(%q): %v", key, err)
	}
}
