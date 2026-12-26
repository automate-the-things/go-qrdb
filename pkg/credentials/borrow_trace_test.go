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

package credentials

import (
	"bytes"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// secure.CopyOut's coordinated borrow must not reach an allocation of
// protected memory.
//
// This is the EXECUTED half of go-qrdb#74's callee trace for this site. The
// callback is secure.CopyOut's make + copy, and the destroy of the transient
// buffer is deliberately outside the borrow; if either moved inside, this
// would hang rather than fail without the guard.
func TestSecureCopyOut_TakesNoNestedBorrow(t *testing.T) {
	defer secure.GuardBorrows(t.Fatalf)()

	const material = "a credential worth protecting"
	sec, err := newSecretCopy(t.Context(), []byte(material))
	if err != nil {
		t.Fatalf("newSecretCopy: %v", err)
	}
	defer sec.Destroy()

	buf, err := sec.Open(t.Context())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	out, err := secure.CopyOut(buf)
	buf.Destroy()
	if err != nil {
		t.Fatalf("secure.CopyOut: %v", err)
	}
	if !bytes.Equal(out, []byte(material)) {
		t.Error("secure.CopyOut returned different bytes than were sealed")
	}
}

// A destroyed secret must report rather than return an empty copy, and must do
// so without taking a nested borrow on the failure path either.
//
// The failure path is checked separately because it is where a Destroy is
// easiest to misplace: a cleanup added inside the borrow is invisible on the
// success path and deadlocks only when something has already gone wrong.
func TestOpenDestroyedSecret_DoesNotBorrowNested(t *testing.T) {
	defer secure.GuardBorrows(t.Fatalf)()

	sec, err := newSecretCopy(t.Context(), []byte("about to be destroyed"))
	if err != nil {
		t.Fatalf("newSecretCopy: %v", err)
	}
	sec.Destroy()

	buf, err := sec.Open(t.Context())
	if err == nil {
		t.Fatal("Open on a destroyed secret returned no error")
	}
	if buf != nil {
		t.Error("Open returned a buffer from a destroyed secret")
	}
}
