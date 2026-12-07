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

//go:build linux

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// ptyFailBound bounds every wait in these tests; reaching it is a
// failure, not a pacing delay.
const ptyFailBound = 10 * time.Second

// testPTY is a real pseudo-terminal pair. Everything the slave side
// writes (prompt, echo) is drained from the master into out.
type testPTY struct {
	master *os.File
	slave  *os.File
	mu     sync.Mutex
	out    bytes.Buffer
}

func openTestPTY(t *testing.T) *testPTY {
	t.Helper()
	if _, err := os.Stat("/dev/ptmx"); err != nil {
		t.Skipf("no /dev/ptmx: %v", err)
	}
	mfd, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open /dev/ptmx: %v", err)
	}
	master := os.NewFile(uintptr(mfd), "/dev/ptmx")
	if err := unix.IoctlSetPointerInt(mfd, unix.TIOCSPTLCK, 0); err != nil {
		_ = master.Close()
		t.Fatalf("unlock pty: %v", err)
	}
	n, err := unix.IoctlGetInt(mfd, unix.TIOCGPTN)
	if err != nil {
		_ = master.Close()
		t.Fatalf("pty number: %v", err)
	}
	slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		_ = master.Close()
		t.Fatalf("open slave: %v", err)
	}
	p := &testPTY{master: master, slave: slave}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		buf := make([]byte, 256)
		for {
			k, err := master.Read(buf)
			if k > 0 {
				p.mu.Lock()
				p.out.Write(buf[:k])
				p.mu.Unlock()
			}
			if err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = slave.Close()
		_ = master.Close()
		<-drained
	})
	return p
}

func (p *testPTY) termios(t *testing.T) unix.Termios {
	t.Helper()
	tio, err := unix.IoctlGetTermios(int(p.slave.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatalf("read slave termios: %v", err)
	}
	return *tio
}

// waitEchoOff waits until the prompt has turned echo off on the slave.
func (p *testPTY) waitEchoOff(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(ptyFailBound)
	for p.termios(t).Lflag&unix.ECHO != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the prompt never turned echo off")
		}
		runtime.Gosched()
	}
}

// output returns what the master has read so far, after a marker the
// slave writes once the call under test returned has arrived: anything
// echoed before it is then in out.
func (p *testPTY) outputAfterMarker(t *testing.T) []byte {
	t.Helper()
	const marker = "\x01end\x01"
	if _, err := io.WriteString(p.slave, marker); err != nil {
		t.Fatalf("write marker: %v", err)
	}
	deadline := time.Now().Add(ptyFailBound)
	for {
		p.mu.Lock()
		got := bytes.Clone(p.out.Bytes())
		p.mu.Unlock()
		if bytes.Contains(got, []byte(marker)) {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatal("marker never reached the master")
		}
		runtime.Gosched()
	}
}

type ptyReadResult struct {
	pin []byte
	err error
}

// syncInput returns once everything written to the master so far is in
// the slave's line discipline: a read on the slave first flushes the
// pty's pending input work. The probe is non-blocking on its own open
// of the slave, so with no complete line queued it consumes nothing.
func (p *testPTY) syncInput(t *testing.T) {
	t.Helper()
	fd, err := unix.Open(p.slave.Name(), unix.O_RDWR|unix.O_NOCTTY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open slave probe: %v", err)
	}
	defer func() { _ = unix.Close(fd) }()
	var b [1]byte
	if n, err := unix.Read(fd, b[:]); n > 0 || !errors.Is(err, unix.EAGAIN) {
		t.Fatalf("probe read on a queue with no line: n %d, err %v", n, err)
	}
}

// nextLine types "next\n" on the master and returns the line the next
// reader of the slave gets.
func (p *testPTY) nextLine(t *testing.T) string {
	t.Helper()
	if _, err := io.WriteString(p.master, "next\n"); err != nil {
		t.Fatalf("type line: %v", err)
	}
	got := make(chan string, 1)
	go func() {
		buf := make([]byte, 64)
		n, _ := p.slave.Read(buf)
		got <- string(buf[:max(n, 0)])
	}()
	select {
	case s := <-got:
		return s
	case <-time.After(ptyFailBound):
		t.Fatal("no line reached the slave")
		return ""
	}
}

// startPTYRead runs readPIN with the real terminal seams on the slave.
func startPTYRead(ctx context.Context, p *testPTY) <-chan ptyReadResult {
	cmd := pinTestCmd(p.slave)
	cmd.SetErr(p.slave)
	cmd.SetContext(ctx)
	done := make(chan ptyReadResult, 1)
	go func() {
		pin, err := readPIN(cmd, &pinInput{flag: "pin", label: "PIN"}, pinRequired)
		done <- ptyReadResult{pin, err}
	}()
	return done
}

func waitPTYRead(t *testing.T, done <-chan ptyReadResult) ptyReadResult {
	t.Helper()
	select {
	case r := <-done:
		return r
	case <-time.After(ptyFailBound):
		t.Fatal("readPIN did not return")
		return ptyReadResult{}
	}
}

// TestReadPIN_PTYSignalCancels: SIGINT and SIGTERM at the no-echo
// prompt (root context from signal.NotifyContext, as in main) end the
// read at once with context.Canceled and restore the echo.
func TestReadPIN_PTYSignalCancels(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) {
			p := openTestPTY(t)
			before := p.termios(t)
			if before.Lflag&unix.ECHO == 0 {
				t.Fatal("fresh pty has echo off")
			}
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			t.Cleanup(stop)

			done := startPTYRead(ctx, p)
			p.waitEchoOff(t)
			// A PIN typed without Enter sits in the canonical queue.
			if _, err := io.WriteString(p.master, "1234"); err != nil {
				t.Fatalf("type PIN: %v", err)
			}
			p.syncInput(t)
			if err := syscall.Kill(os.Getpid(), sig); err != nil {
				t.Fatalf("kill: %v", err)
			}
			r := waitPTYRead(t, done)
			if !errors.Is(r.err, context.Canceled) {
				t.Fatalf("want context.Canceled, got %v", r.err)
			}
			if r.pin != nil {
				t.Fatalf("canceled read returned a PIN")
			}
			if after := p.termios(t); after != before {
				t.Fatalf("terminal state not restored: lflag %#x, want %#x", after.Lflag, before.Lflag)
			}
			// The next foreground reader gets only what is typed after
			// the prompt ended, not the unterminated PIN.
			if got := p.nextLine(t); got != "next\n" {
				t.Fatalf("unterminated PIN left for the next reader: %q", got)
			}
		})
	}
}

// TestReadPIN_PTYReadsLine: the real prompt reads one line with echo
// off, returns the PIN and restores the echo.
func TestReadPIN_PTYReadsLine(t *testing.T) {
	p := openTestPTY(t)
	before := p.termios(t)
	done := startPTYRead(context.Background(), p)
	p.waitEchoOff(t)
	if _, err := io.WriteString(p.master, "2468\n"); err != nil {
		t.Fatalf("type PIN: %v", err)
	}
	r := waitPTYRead(t, done)
	if r.err != nil || string(r.pin) != "2468" {
		t.Fatalf("got %q, %v; want \"2468\"", r.pin, r.err)
	}
	if after := p.termios(t); after != before {
		t.Fatalf("terminal state not restored: lflag %#x, want %#x", after.Lflag, before.Lflag)
	}
	out := p.outputAfterMarker(t)
	if bytes.Contains(out, []byte("2468")) {
		t.Fatalf("PIN echoed to the terminal: %q", out)
	}
	if !bytes.Contains(out, []byte("PIN: ")) {
		t.Fatalf("prompt missing from terminal output: %q", out)
	}
}
