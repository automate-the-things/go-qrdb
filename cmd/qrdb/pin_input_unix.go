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

//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

// readPasswordContext reads one line from the terminal fd with echo
// off, like term.ReadPassword, but returns ctx.Err() as soon as ctx is
// done: the read waits in select(2) on fd and on a self-pipe that a
// watcher goroutine writes when ctx ends. The terminal state saved on
// entry is restored on every return path; on cancellation the pending
// input queue is flushed first, so an unterminated PIN is discarded.
func readPasswordContext(ctx context.Context, fd int) ([]byte, error) {
	if fd < 0 || fd >= unix.FD_SETSIZE {
		return nil, fmt.Errorf("terminal fd %d out of select range", fd)
	}
	saved, err := term.GetState(fd)
	if err != nil {
		return nil, err
	}
	defer func() { _ = term.Restore(fd, saved) }()

	tio, err := unix.IoctlGetTermios(fd, ioctlReadTermios)
	if err != nil {
		return nil, err
	}
	tio.Lflag &^= unix.ECHO
	tio.Lflag |= unix.ICANON | unix.ISIG
	tio.Iflag |= unix.ICRNL
	if err := unix.IoctlSetTermios(fd, ioctlWriteTermios, tio); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = flushTerminalInput(fd)
		return nil, err
	}

	var pipe [2]int
	if err := unix.Pipe(pipe[:]); err != nil {
		return nil, err
	}
	unix.CloseOnExec(pipe[0])
	unix.CloseOnExec(pipe[1])
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-ctx.Done():
			_, _ = unix.Write(pipe[1], []byte{0})
		case <-done:
		}
	}()
	defer func() {
		close(done)
		wg.Wait()
		_ = unix.Close(pipe[0])
		_ = unix.Close(pipe[1])
	}()
	b, err := readPasswordLine(ctx, fd, pipe[0])
	if err != nil && ctx.Err() != nil {
		// A PIN typed without Enter is still in the canonical input
		// queue: discard it before the deferred restore so the next
		// foreground reader (the shell) never sees it.
		_ = flushTerminalInput(fd)
	}
	return b, err
}

// readPasswordLine reads up to the newline from fd one byte at a time,
// waiting in select(2) on fd and wake. Bytes past maxPINBytes+1 are
// read and dropped so the caller sees an oversize PIN and the rest of
// the line does not leak into the next read. EOF with nothing read is
// io.EOF, as with term.ReadPassword.
func readPasswordLine(ctx context.Context, fd, wake int) ([]byte, error) {
	buf := make([]byte, 0, maxPINBytes+1)
	var one [1]byte
	defer clear(one[:])
	fail := func(err error) ([]byte, error) {
		clear(buf[:cap(buf)])
		return nil, err
	}
	nfd := max(fd, wake) + 1
	for {
		var rset unix.FdSet
		rset.Set(fd)
		rset.Set(wake)
		if _, err := unix.Select(nfd, &rset, nil, nil, nil); err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return fail(err)
		}
		if rset.IsSet(wake) {
			return fail(ctx.Err())
		}
		if !rset.IsSet(fd) {
			continue
		}
		n, err := unix.Read(fd, one[:])
		if err != nil {
			if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
				continue
			}
			return fail(err)
		}
		if n == 0 {
			if len(buf) == 0 {
				return fail(io.EOF)
			}
			break
		}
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
	}
	return buf, nil
}

// openPINFile opens path read-only without following a final symlink.
// O_NONBLOCK keeps a FIFO from blocking the open; the caller refuses
// anything but a regular file after fstat.
func openPINFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
}

// checkPINFileAccess refuses a PIN file that grants group or other any
// access, or that the effective uid does not own.
func checkPINFileAccess(_ *os.File, fi os.FileInfo) error {
	if perm := fi.Mode().Perm(); perm&0o077 != 0 {
		return fmt.Errorf("mode %04o grants group or other access; chmod 600 it", perm)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return errors.New("cannot read the file owner")
	}
	if euid := os.Geteuid(); int(st.Uid) != euid {
		return fmt.Errorf("owned by uid %d, not the caller (uid %d)", st.Uid, euid)
	}
	return nil
}
