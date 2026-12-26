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

//go:build !unix && !windows

package main

import "errors"

// openPINConsole: there is no console to prompt on; use --<pin>-stdin.
func openPINConsole(int) (pinConsole, error) {
	return nil, errors.New("no console PIN prompt on this platform; use --<pin>-stdin")
}
