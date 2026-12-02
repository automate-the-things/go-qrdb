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

//go:build !unix

package main

import (
	"context"
	"errors"
	"os"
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

// errPINFileUnsupported: the owner and no-follow checks a PIN file
// needs are unix-only; elsewhere use the prompt or --<pin>-stdin.
var errPINFileUnsupported = errors.New("PIN files are supported on unix only; use the prompt or --<pin>-stdin")

func openPINFile(string) (*os.File, error) { return nil, errPINFileUnsupported }

func pinFileOwner(os.FileInfo) error { return errPINFileUnsupported }
