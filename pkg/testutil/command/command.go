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

// Package command builds the commands tests of the build run. The program of
// each is fixed and found on PATH; a test chooses the arguments only.
package command

import "os/exec"

// Bash returns a bash command.
func Bash(args ...string) *exec.Cmd { return with(exec.Command("bash"), args) }

// Git returns a git command.
func Git(args ...string) *exec.Cmd { return with(exec.Command("git"), args) }

// Go returns a go command.
func Go(args ...string) *exec.Cmd { return with(exec.Command("go"), args) }

// Make returns a make command.
func Make(args ...string) *exec.Cmd { return with(exec.Command("make"), args) }

// Sh returns an sh command.
func Sh(args ...string) *exec.Cmd { return with(exec.Command("sh"), args) }

// with adds args to cmd.
func with(cmd *exec.Cmd, args []string) *exec.Cmd {
	cmd.Args = append(cmd.Args, args...)
	return cmd
}
