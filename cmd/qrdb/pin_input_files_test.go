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
	"io"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// TestReadPINPair_RootInitBothFromFiles: root init takes both PINs from
// owner-only files with stdin redirected and no terminal, on every
// platform with PIN files (unix by mode and uid, Windows by DACL), so
// automation can bootstrap a node without a prompt or argv PINs.
func TestReadPINPair_RootInitBothFromFiles(t *testing.T) {
	cmd := &cobra.Command{Use: "init"}
	cmd.SetIn(strings.NewReader("not a PIN\n"))
	cmd.SetErr(io.Discard)
	so := &pinInput{flag: "so-pin", label: "SO PIN", file: testPINFile(t, "so-1357")}
	user := &pinInput{flag: "user-pin", label: "User PIN", file: testPINFile(t, "user-2468")}
	sp, up, err := readPINPair(cmd, so, user, "passphrase", "init")
	if err != nil || string(sp) != "so-1357" || string(up) != "user-2468" {
		t.Fatalf("both PINs from files: %q %q %v", sp, up, err)
	}
}
