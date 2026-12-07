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

package shardstart

import (
	"errors"
	"testing"
)

type knownPauser struct{}

var errKnownGate = errors.New("known gate")

func init() {
	Register(nil)
	Register(func(pauser any) (Gate, bool) {
		if _, ok := pauser.(knownPauser); !ok {
			return nil, false
		}
		return func() (func(), error) { return nil, errKnownGate }, true
	})
}

func TestOf_ReturnsTheRegisteredGate(t *testing.T) {
	gate := Of(knownPauser{})
	if gate == nil {
		t.Fatal("Of(knownPauser) = nil, want the registered gate")
	}
	if _, err := gate(); !errors.Is(err, errKnownGate) {
		t.Fatalf("gate() = %v, want errKnownGate", err)
	}
}

func TestOf_UnknownOrNilPauserHasNoGate(t *testing.T) {
	if Of(struct{}{}) != nil {
		t.Fatal("Of(unknown) != nil")
	}
	if Of(nil) != nil {
		t.Fatal("Of(nil) != nil")
	}
}
