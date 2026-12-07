// Copyright 2026 Jeremy Hahn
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
