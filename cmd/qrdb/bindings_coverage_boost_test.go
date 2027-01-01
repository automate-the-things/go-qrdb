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

// bindings_coverage_boost_test.go checks which flags the rag ingest and
// barrier rekey commands require and refuse.
package main

import (
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
)

// ---------------------------------------------------------------------------
// rag ingest refuses a call without its required flags
// ---------------------------------------------------------------------------

func TestRAGIngestCmd_MissingRequiredFlags(t *testing.T) {
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	// A binary built without vector support has no rag command. The build
	// decides which answer is right, not the command tree under test.
	want := `unknown command "rag"`
	if capabilities.Has("vector") {
		want = `required flag(s) "id", "namespace", "text" not set`
	}
	_, err := executeCommand(root, "rag", "ingest")
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("rag ingest without flags: err = %v, want it to contain %q", err, want)
	}
}

// ---------------------------------------------------------------------------
// barrier rekey refuses the flags of a barrier strategy
// ---------------------------------------------------------------------------

func TestValidateBarrierRekeyFlags_EmptyStrategy(t *testing.T) {
	// A rekey is a round of the enrolled share holders: the command takes no
	// strategy, so the flag is refused before any request is sent.
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	_, err := executeCommand(root, "barrier", "rekey",
		"--strategy", "shamir",
		"--threshold", "2",
		"--shares", "3",
	)
	if err == nil || !strings.Contains(err.Error(), "unknown flag: --strategy") {
		t.Fatalf("barrier rekey --strategy shamir: err = %v, want the unknown flag refused", err)
	}
}

func TestValidateBarrierRekeyFlags_PassphraseStrategy(t *testing.T) {
	// The passphrase strategy is refused as well: no flag of the rekey
	// command puts a new passphrase on the command line.
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	for _, args := range [][]string{
		{"--strategy", "passphrase"},
		{"--new-passphrase", "newpass"},
	} {
		_, err := executeCommand(root, append([]string{"barrier", "rekey"}, args...)...)
		if err == nil || !strings.Contains(err.Error(), "unknown flag: "+args[0]) {
			t.Errorf("barrier rekey %s: err = %v, want the unknown flag refused", args[0], err)
		}
	}
}
