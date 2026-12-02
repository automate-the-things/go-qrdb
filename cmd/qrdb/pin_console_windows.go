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

//go:build windows

package main

import (
	"errors"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/sys/windows"
)

// errPINInvalidUTF16 is the error for console input that does not convert
// to valid UTF-8 (a lone UTF-16 surrogate).
var errPINInvalidUTF16 = errors.New("PIN typed at the console is not valid Unicode (lone UTF-16 surrogate)")

// winConsole is the Windows console input handle the PIN prompt reads.
type winConsole struct {
	h     windows.Handle
	saved uint32
	// pending holds the UTF-8 bytes of the last rune read and not yet
	// handed out: pending[off:npend].
	pending    [utf8.UTFMax]byte
	npend, off int
}

// openPINConsole saves the console input mode of fd.
func openPINConsole(fd int) (pinConsole, error) {
	c := &winConsole{h: windows.Handle(fd)}
	if err := windows.GetConsoleMode(c.h, &c.saved); err != nil {
		return nil, err
	}
	return c, nil
}

// noEcho sets the mode term.ReadPassword uses: echo off, line input and
// Ctrl-C processing on.
func (c *winConsole) noEcho() error {
	mode := c.saved &^ windows.ENABLE_ECHO_INPUT
	mode |= windows.ENABLE_PROCESSED_INPUT | windows.ENABLE_LINE_INPUT
	return windows.SetConsoleMode(c.h, mode)
}

func (c *winConsole) restore() error { return windows.SetConsoleMode(c.h, c.saved) }

func (c *winConsole) discardInput() error { return windows.FlushConsoleInputBuffer(c.h) }

// readLine reads one line through readConsoleLine, the shared line
// editor, from Read below, which reads UTF-16 and yields UTF-8.
func (c *winConsole) readLine() ([]byte, error) {
	defer clear(c.pending[:])
	c.npend, c.off = 0, 0
	return readConsoleLine(c)
}

// Read reads console input as UTF-16 with ReadConsoleW, as
// golang.org/x/term does on Windows, so the PIN does not depend on the
// console input code page, and yields it as UTF-8 bytes. openPINConsole
// only succeeds on a console handle, so a redirected stdin never reaches
// here. One UTF-16 unit (two for a surrogate pair) is read per call and
// its UTF-8 bytes are handed out from c.pending, which readLine wipes.
// A lone surrogate is an error. It never changes the console mode.
func (c *winConsole) Read(p []byte) (int, error) {
	if c.off == c.npend {
		var u [2]uint16
		defer clear(u[:])
		n, err := c.readUnit(&u[0])
		if n == 0 || err != nil {
			return 0, err
		}
		units := u[:1]
		if utf16.IsSurrogate(rune(u[0])) {
			if n, err = c.readUnit(&u[1]); err != nil {
				return 0, err
			}
			units = u[:1+n]
		}
		b, err := utf16ToPIN(units)
		if err != nil {
			return 0, err
		}
		c.npend, c.off = copy(c.pending[:], b), 0
		clear(b)
	}
	n := copy(p, c.pending[c.off:c.npend])
	c.off += n
	return n, nil
}

// readUnit reads one UTF-16 unit into u; 0 units means end of input.
func (c *winConsole) readUnit(u *uint16) (int, error) {
	var n uint32
	if err := windows.ReadConsole(c.h, u, 1, &n, nil); err != nil {
		return 0, err
	}
	return int(n), nil
}

// utf16ToPIN converts console UTF-16 input to UTF-8 in a new buffer. A
// lone surrogate is an error, never U+FFFD, so the PIN is exactly what a
// UTF-8 PIN file with the same characters holds. The buffer is sized up
// front so no partial copy is left behind, and wiped on error.
func utf16ToPIN(u []uint16) ([]byte, error) {
	buf := make([]byte, 0, 3*len(u))
	for i := 0; i < len(u); i++ {
		r := rune(u[i])
		if utf16.IsSurrogate(r) {
			if i+1 >= len(u) {
				clear(buf[:cap(buf)])
				return nil, errPINInvalidUTF16
			}
			r = utf16.DecodeRune(r, rune(u[i+1]))
			if r == utf8.RuneError {
				clear(buf[:cap(buf)])
				return nil, errPINInvalidUTF16
			}
			i++
		}
		buf = utf8.AppendRune(buf, r)
	}
	return buf, nil
}
