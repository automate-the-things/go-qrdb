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
	"golang.org/x/sys/windows"
)

// winConsole is the Windows console input handle the PIN prompt reads.
type winConsole struct {
	h     windows.Handle
	saved uint32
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

func (c *winConsole) readLine() ([]byte, error) { return readConsoleLine(c) }

// Read reads console input without touching the console mode.
func (c *winConsole) Read(p []byte) (int, error) { return windows.Read(c.h, p) }
