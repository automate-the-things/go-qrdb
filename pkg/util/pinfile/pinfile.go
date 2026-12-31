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

// Package pinfile reads a secret (a PIN) from a file only when the file is
// private to its caller: a regular file, never opened through a final
// symlink, owned by the caller and granting nobody else access (unix: mode
// 0600 or stricter and the effective uid's; Windows: the DACL check).
// It is for the PIN file flags of the server. The qrdb CLI imports only
// sdk/go, so cmd/qrdb keeps its own copy of the check (readPINFile).
package pinfile

import (
	"bytes"
	"errors"
	"fmt"
	"io"
)

// Read returns the secret in the file at path with one trailing newline
// ("\n" or "\r\n") stripped. It refuses a file that is not regular, that
// fails the platform's owner and access check, or whose secret is longer
// than maxLen bytes; the error text is the reason, for the caller to wrap with
// the flag it came from. An empty file is an empty secret and no error: a
// caller that needs a PIN refuses it. The caller wipes the returned bytes.
func Read(path string, maxLen int) ([]byte, error) {
	f, err := open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	if err := checkAccess(f, fi); err != nil {
		return nil, err
	}
	return readSecret(f, maxLen)
}

// readSecret reads the secret from r. It returns no bytes beside an error and
// leaves none in its buffer.
func readSecret(r io.Reader, maxLen int) ([]byte, error) {
	// Room for the secret, "\r\n" and one byte to detect an oversize file.
	buf := make([]byte, maxLen+3)
	n, err := io.ReadFull(r, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		clear(buf)
		return nil, err
	}
	if line, ok := bytes.CutSuffix(buf[:n], []byte{'\n'}); ok {
		n = len(bytes.TrimSuffix(line, []byte{'\r'}))
	}
	if n > maxLen {
		clear(buf)
		return nil, fmt.Errorf("longer than %d bytes", maxLen)
	}
	clear(buf[n:])
	return buf[:n:n], nil
}
