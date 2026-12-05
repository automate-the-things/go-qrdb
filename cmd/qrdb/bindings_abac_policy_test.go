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

package main

import (
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// Every ABACPolicyBinding method refuses with the not-connected error
// before any client call when the desktop has no connection.
func TestABACPolicyBinding_NotConnected(t *testing.T) {
	b := NewABACPolicyBinding(testLogger(t), NewConnectionBinding(testLogger(t)))

	_, err := b.Create(&sdk.ABACPolicy{})
	assertNotConnected(t, err)

	_, err = b.Get("", "p")
	assertNotConnected(t, err)

	_, err = b.List("")
	assertNotConnected(t, err)

	_, err = b.Update(&sdk.ABACPolicy{})
	assertNotConnected(t, err)

	assertNotConnected(t, b.Delete("", "p"))
}
