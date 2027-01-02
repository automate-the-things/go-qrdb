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

package main

import (
	"context"
	"errors"
	"io"
)

// pinConsole is the console the non-Unix PIN prompt drives. Only
// noEcho and restore change the console mode; readLine and
// discardInput never do, so the prompt alone decides the last mode
// change.
type pinConsole interface {
	// noEcho turns input echo off, keeping line input and Ctrl-C.
	noEcho() error
	// restore puts back the mode the console had before noEcho.
	restore() error
	// discardInput drops typed but unread input (a PIN without Enter).
	discardInput() error
	// readLine blocks until a line or end of input.
	readLine() ([]byte, error)
}

// pinConsoleGo starts the reader goroutine; tests replace it to hold the
// reader back until after cancellation.
var pinConsoleGo = func(f func()) { go f() }

// readConsolePassword reads one line from c with echo off and returns
// ctx.Err() as soon as ctx is done. Echo goes off synchronously, before
// the reader starts, and the reader never changes the console mode, so
// the restore on return is the last mode change however the reader's
// start-up and cancellation interleave. Best effort: a console read
// cannot be interrupted, so after cancellation the reader stays blocked
// until input arrives or the process ends, and wipes what it read.
func readConsolePassword(ctx context.Context, c pinConsole) ([]byte, error) {
	if err := c.noEcho(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = c.discardInput()
		_ = c.restore()
		return nil, err
	}
	type result struct {
		b   []byte
		err error
	}
	ch := make(chan result, 1)
	pinConsoleGo(func() {
		if err := ctx.Err(); err != nil {
			ch <- result{nil, err}
			return
		}
		b, err := c.readLine()
		ch <- result{b, err}
	})
	select {
	case r := <-ch:
		if err := c.restore(); err != nil && r.err == nil {
			clear(r.b)
			return nil, err
		}
		return r.b, r.err
	case <-ctx.Done():
		_ = c.discardInput()
		_ = c.restore()
		go func() { clear((<-ch).b) }()
		return nil, ctx.Err()
	}
}

// readConsoleLine reads one line from r a byte at a time, as
// term.ReadPassword does: "\r\n" or "\n" ends it, backspace erases, and
// bytes past maxPINBytes+1 are dropped so the caller sees an oversize PIN.
func readConsoleLine(r io.Reader) ([]byte, error) {
	buf := make([]byte, 0, maxPINBytes+1)
	var one [1]byte
	defer clear(one[:])
	for {
		n, err := r.Read(one[:])
		if n == 1 {
			switch one[0] {
			case '\n':
				if l := len(buf); l > 0 && buf[l-1] == '\r' {
					buf[l-1] = 0
					buf = buf[:l-1]
				}
				return buf, nil
			case '\b':
				if l := len(buf); l > 0 && l <= maxPINBytes {
					buf[l-1] = 0
					buf = buf[:l-1]
				}
			default:
				if len(buf) < cap(buf) {
					buf = append(buf, one[0])
				}
			}
			continue
		}
		if err == nil || errors.Is(err, io.EOF) {
			if len(buf) == 0 {
				return nil, io.EOF
			}
			return buf, nil
		}
		clear(buf[:cap(buf)])
		return nil, err
	}
}
