// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mcpstart

import (
	"errors"
	"net"
	"testing"
)

// TestMethodRuleRefusal: with no refusal registered (pkg/api/mcp not linked)
// the check passes; once registered it runs on the server it is given and
// returns the registered refusal's error.
func TestMethodRuleRefusal(t *testing.T) {
	saved := methodRuleRefusal
	t.Cleanup(func() { methodRuleRefusal = saved })

	methodRuleRefusal = nil
	if err := MethodRuleRefusal("srv"); err != nil {
		t.Fatalf("MethodRuleRefusal with none registered = %v, want nil", err)
	}

	errRefused := errors.New("refused")
	var got any
	SetMethodRuleRefusal(func(srv any) error {
		got = srv
		return errRefused
	})
	if err := MethodRuleRefusal("srv"); !errors.Is(err, errRefused) {
		t.Fatalf("MethodRuleRefusal = %v, want the registered refusal's error", err)
	}
	if got != "srv" {
		t.Fatalf("the registered refusal ran on %v, want the server passed in", got)
	}
}

// TestPreboundListener: with no accessor registered the server has no
// prebound listener; once registered it returns the accessor's listener for
// the server it is given.
func TestPreboundListener(t *testing.T) {
	saved := preboundListener
	t.Cleanup(func() { preboundListener = saved })

	preboundListener = nil
	if ln := PreboundListener("srv"); ln != nil {
		t.Fatalf("PreboundListener with none registered = %v, want nil", ln)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	var got any
	SetPreboundListener(func(srv any) net.Listener {
		got = srv
		return ln
	})
	if l := PreboundListener("srv"); l != ln {
		t.Fatalf("PreboundListener = %v, want the accessor's listener", l)
	}
	if got != "srv" {
		t.Fatalf("the accessor ran on %v, want the server passed in", got)
	}
}
