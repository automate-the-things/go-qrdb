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
