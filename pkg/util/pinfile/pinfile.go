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

// Package pinfile reads a secret (a PIN) from a file only when the file is
// private to its caller: a regular file, never opened through a final
// symlink, owned by the caller and granting nobody else access (unix: mode
// 0600 or stricter and the effective uid's; Windows: the DACL check).
// qrdbd's offline bootstrap reads its --restore-*-pin-file flags through it.
// The qrdb CLI imports only sdk/go, so cmd/qrdb keeps its own copy of the
// same check (readPINFile); the two refuse the same files.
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
// than max bytes; the error text is the reason, for the caller to wrap with
// the flag it came from. The caller wipes the returned bytes.
func Read(path string, max int) ([]byte, error) {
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
	// Room for the secret, "\r\n" and one byte to detect an oversize file.
	buf := make([]byte, max+3)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		clear(buf)
		return nil, err
	}
	if line, ok := bytes.CutSuffix(buf[:n], []byte{'\n'}); ok {
		n = len(bytes.TrimSuffix(line, []byte{'\r'}))
	}
	if n > max {
		clear(buf)
		return nil, fmt.Errorf("longer than %d bytes", max)
	}
	clear(buf[n:])
	return buf[:n:n], nil
}
