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

package engine_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestSystemKeyPrefixIsTheReservedPrefix pins engine.IsSystemKey to the
// reserved namespace the credential store writes under.
func TestSystemKeyPrefixIsTheReservedPrefix(t *testing.T) {
	if !engine.IsSystemKey([]byte(kvstore.ReservedPrefixSystem + "credentials/x")) {
		t.Fatal("a key under kvstore.ReservedPrefixSystem is not a system key")
	}
	if engine.IsSystemKey([]byte("credentials/x")) {
		t.Fatal("an ordinary key is a system key")
	}
}

// TestKeyInScope_SystemKeyIsInNoScope proves the per-write maintenance path
// (which asks KeyInScope) never indexes a system key, bare index included.
func TestKeyInScope_SystemKeyIsInNoScope(t *testing.T) {
	key := []byte("__sys:credentials/x")
	for _, scope := range [][]byte{nil, []byte("__sys:"), []byte("__sys:credentials/")} {
		if engine.KeyInScope(scope, key) {
			t.Errorf("KeyInScope(%q, %q) = true, want false", scope, key)
		}
	}
	if !engine.KeyInScope(nil, []byte("users/alice")) {
		t.Error("an ordinary key is out of a bare index's scope")
	}
}
