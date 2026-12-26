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

//go:build !integration

package main

import (
	"strings"
	"testing"
)

// TestCACmd_NoInfoOrBundle requires `ca info` and `ca bundle`, which printed
// the certificate list under another name, to be unregistered: Find resolves
// no further than the group and leaves the word unconsumed.
func TestCACmd_NoInfoOrBundle(t *testing.T) {
	for _, name := range []string{"info", "bundle"} {
		cmd, remaining, err := newRootCmd().Find([]string{"ca", name})
		if err != nil {
			t.Fatalf("Find(ca %s): %v", name, err)
		}
		if cmd.Name() != "ca" || len(remaining) != 1 || remaining[0] != name {
			t.Errorf("ca %s resolved to %q with remaining %v, want the ca group and [%q]", name, cmd.CommandPath(), remaining, name)
		}
	}
}

// TestNewCACmd_GroupHelpDoesNotOverpromise guards against re-introducing
// the misleading group-level Long description for the "ca" command group.
func TestNewCACmd_GroupHelpDoesNotOverpromise(t *testing.T) {
	cmd := newCACmd()
	if strings.Contains(cmd.Long, "DN, fingerprint, validity") {
		t.Errorf("ca group Long must not advertise standalone CA metadata, which no subcommand delivers, got: %q", cmd.Long)
	}
	if strings.Contains(cmd.Long, "CA + chain") {
		t.Errorf("ca group Long must not advertise a standalone CA+chain bundle export, got: %q", cmd.Long)
	}
}
