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

import (
	"errors"
	"os"
)

// errPINFileUnsupported: a PIN file needs an owner and access check this
// platform has no implementation of (unix checks the mode and uid,
// Windows the DACL); use the prompt or --<pin>-stdin.
var errPINFileUnsupported = errors.New("PIN files are supported on unix and Windows only; use the prompt or --<pin>-stdin")

func openPINFile(string) (*os.File, error) { return nil, errPINFileUnsupported }

func checkPINFileAccess(*os.File, os.FileInfo) error { return errPINFileUnsupported }
