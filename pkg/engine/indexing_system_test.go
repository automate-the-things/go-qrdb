// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
