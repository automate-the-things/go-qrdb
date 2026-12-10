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

package errclass

import (
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClassify_HomeEnginesExhaustedIsResourceExhausted: every tenant home
// engine busy at max_open is a limit to back off from and retry, whether it
// arrives bare, %w-wrapped, or inside the data-plane read wrapper that would
// otherwise report it as a server fault.
func TestClassify_HomeEnginesExhaustedIsResourceExhausted(t *testing.T) {
	exhausted := &localengine.HomeEnginesExhaustedError{MaxOpen: 4}
	cases := []struct {
		name string
		err  error
	}{
		{"bare", exhausted},
		{"wrapped", fmt.Errorf("open home of tenant acme: %w", exhausted)},
		{"inside a read", &service.ReadError{Err: exhausted}},
	}
	for _, tc := range cases {
		if got := Classify(tc.err); got != ResourceExhausted {
			t.Errorf("%s: Classify(%T) = %v, want %v", tc.name, tc.err, got, ResourceExhausted)
		}
	}
}

// TestClassify_HomeEnginesRowClaimsNoOtherLocalEngineError: the row matches
// the exhausted refusal only, not the node store's own open failures.
func TestClassify_HomeEnginesRowClaimsNoOtherLocalEngineError(t *testing.T) {
	for _, err := range []error{
		&localengine.ObjstoreBarrierSealedError{},
		&localengine.ObjstoreNotLinkedError{},
		&localengine.FileLimitError{Limit: 64, Required: 128},
	} {
		if got := Classify(err); got == ResourceExhausted {
			t.Errorf("Classify(%T) = ResourceExhausted; the home-engines row must claim only *localengine.HomeEnginesExhaustedError", err)
		}
	}
}
