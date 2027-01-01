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

package clustermig

import (
	"errors"
	"io/fs"
	"os"
)

// fileOwner cannot determine a file's owner off unix, so every credential
// file is refused there.
func fileOwner(fs.FileInfo) (int, bool) { return 0, false }

// errNoSafeOpen is why a credential file is refused on a platform that
// cannot open it without following a symlink.
var errNoSafeOpen = errors.New("clustermig: credential files cannot be opened safely on this platform")

// openCredentialDir refuses off unix, where the directory cannot be opened
// without following a symlink. A var, matching owner_unix.go's seam, so a
// test can override it identically on every platform.
var openCredentialDir = func(string) (*os.File, error) { return nil, errNoSafeOpen }

// openCredentialAt refuses off unix; it is never reached there, because
// openCredentialDir refuses first.
func openCredentialAt(*os.File, string) (*os.File, error) { return nil, errNoSafeOpen }
