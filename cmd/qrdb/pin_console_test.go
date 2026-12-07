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

package main

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
)

// fakeConsole records every console operation; readLine closes reading
// (when set) and returns line once release is closed (at once when nil).
type fakeConsole struct {
	mu      sync.Mutex
	ops     []string
	echo    bool
	line    string
	reading chan struct{}
	release chan struct{}
}

func newFakeConsole(line string) *fakeConsole { return &fakeConsole{echo: true, line: line} }

func (c *fakeConsole) record(op string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ops = append(c.ops, op)
	switch op {
	case "noEcho":
		c.echo = false
	case "restore":
		c.echo = true
	}
}

func (c *fakeConsole) snapshot() ([]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.ops), c.echo
}

func (c *fakeConsole) noEcho() error       { c.record("noEcho"); return nil }
func (c *fakeConsole) restore() error      { c.record("restore"); return nil }
func (c *fakeConsole) discardInput() error { c.record("discard"); return nil }
func (c *fakeConsole) readLine() ([]byte, error) {
	c.record("read")
	if c.reading != nil {
		close(c.reading)
	}
	if c.release != nil {
		<-c.release
	}
	return readConsoleLine(strings.NewReader(c.line))
}

// holdConsoleReader keeps readConsolePassword's reader goroutine from
// starting: the reader is delivered on the returned channel instead.
func holdConsoleReader(t *testing.T) <-chan func() {
	t.Helper()
	held := make(chan func(), 1)
	old := pinConsoleGo
	pinConsoleGo = func(f func()) { held <- f }
	t.Cleanup(func() { pinConsoleGo = old })
	return held
}

func TestReadConsolePasswordReadsWithEchoOff(t *testing.T) {
	c := newFakeConsole("1234\r\n")
	b, err := readConsolePassword(context.Background(), c)
	if err != nil || string(b) != "1234" {
		t.Fatalf("got %q, %v; want 1234", b, err)
	}
	ops, echo := c.snapshot()
	if want := []string{"noEcho", "read", "restore"}; !slices.Equal(ops, want) || !echo {
		t.Fatalf("ops %v echo %v; want %v echo on", ops, echo, want)
	}
}

// Codex round 6 P1: cancellation before the reader goroutine starts must
// leave echo on; the reader may not change the mode after the restore.
func TestReadConsolePasswordCancelBeforeReaderStarts(t *testing.T) {
	held := holdConsoleReader(t)
	c := newFakeConsole("1234\n")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := readConsolePassword(ctx, c)
		done <- err
	}()
	// noEcho has run synchronously before the reader was handed over;
	// cancel while the reader has not started yet.
	reader := <-held
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v; want context.Canceled", err)
	}
	reader()
	ops, echo := c.snapshot()
	if want := []string{"noEcho", "discard", "restore"}; !slices.Equal(ops, want) || !echo {
		t.Fatalf("ops %v echo %v; want %v echo on", ops, echo, want)
	}
}

func TestReadConsolePasswordCancelWhileReading(t *testing.T) {
	c := newFakeConsole("1234\n")
	c.release = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	readerDone := make(chan struct{})
	old := pinConsoleGo
	pinConsoleGo = func(f func()) { go func() { defer close(readerDone); f() }() }
	t.Cleanup(func() { pinConsoleGo = old })
	c.reading = make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := readConsolePassword(ctx, c)
		done <- err
	}()
	<-c.reading
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v; want context.Canceled", err)
	}
	close(c.release)
	<-readerDone
	ops, echo := c.snapshot()
	if want := []string{"noEcho", "read", "discard", "restore"}; !slices.Equal(ops, want) || !echo {
		t.Fatalf("ops %v echo %v; want %v echo on", ops, echo, want)
	}
}

func TestReadConsolePasswordCanceledOnEntry(t *testing.T) {
	c := newFakeConsole("1234\n")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := readConsolePassword(ctx, c); !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v; want context.Canceled", err)
	}
	ops, echo := c.snapshot()
	if want := []string{"noEcho", "discard", "restore"}; !slices.Equal(ops, want) || !echo {
		t.Fatalf("ops %v echo %v; want %v echo on", ops, echo, want)
	}
}

func TestReadConsoleLine(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		err      error
	}{
		{"1234\r\n", "1234", nil},
		{"1234\n", "1234", nil},
		{"12x\b34\n", "1234", nil},
		{"1234", "1234", nil},
		{"", "", io.EOF},
		{strings.Repeat("9", maxPINBytes+10) + "\n", strings.Repeat("9", maxPINBytes+1), nil},
	} {
		b, err := readConsoleLine(strings.NewReader(tc.in))
		if !errors.Is(err, tc.err) || string(b) != tc.want {
			t.Errorf("readConsoleLine(%q) = %q, %v; want %q, %v", tc.in, b, err, tc.want, tc.err)
		}
	}
}
