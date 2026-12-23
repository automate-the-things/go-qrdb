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

//go:build !unix

package main

import (
	"context"
)

// readPasswordContext reads a line from the console fd with echo off
// and returns ctx.Err() as soon as ctx is done, restoring the console
// mode saved on entry as the last mode change (readConsolePassword).
func readPasswordContext(ctx context.Context, fd int) ([]byte, error) {
	c, err := openPINConsole(fd)
	if err != nil {
		return nil, err
	}
	return readConsolePassword(ctx, c)
}
