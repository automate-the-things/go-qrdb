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

//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// cliStallHelperEnv set to cliStallHelperMode makes TestMain run
// cliStallHelper instead of the tests: the test binary re-executed as a CLI
// that never returns. Any other value is ignored, and the helper reports
// readiness only on the pipe its parent passes it, never on a path named by
// the environment, so an inherited value cannot touch a file.
const (
	cliStallHelperEnv  = "QRDB_INTEGRATION_CLI_STALL_HELPER"
	cliStallHelperMode = "stall"
	// cliStallReadyFD is the descriptor of the readiness pipe's write end
	// in the helper: the first of cmd.ExtraFiles.
	cliStallReadyFD = 3
)

const (
	// cliStallStartupWatchdog bounds how long the re-executed test binary may
	// take to start and reach cliStallHelper on a loaded runner; the step
	// deadline under test starts only once it is there.
	cliStallStartupWatchdog = 2 * time.Minute
	// cliStallReapSlack is the scheduling slack, beyond the step deadline and
	// WaitDelay, for the runtime to print its dump and the child to be reaped.
	cliStallReapSlack = 5 * time.Second
	// cliStallCPUWork is the CPU time the stall helper burns before it
	// blocks, so the step's reported CPU times are measurably nonzero.
	cliStallCPUWork = 50 * time.Millisecond
)

// cliStallHelper burns cliStallCPUWork of CPU, writes one byte to the
// readiness pipe on cliStallReadyFD, then blocks forever, standing in for a
// qrdb CLI stalled past its step deadline. It is a named function so a
// goroutine dump names it.
func cliStallHelper() {
	if err := burnCPU(cliStallCPUWork); err != nil {
		fmt.Fprintln(os.Stderr, "cliStallHelper:", err)
		os.Exit(2)
	}
	if err := signalCLIStallReady(os.NewFile(cliStallReadyFD, "ready")); err != nil {
		fmt.Fprintln(os.Stderr, "cliStallHelper:", err)
		os.Exit(2)
	}
	select {}
}

// signalCLIStallReady writes one byte to ready, refusing anything but a pipe:
// a process that inherited the helper mode without a parent's pipe exits.
func signalCLIStallReady(ready *os.File) error {
	if ready == nil {
		return fmt.Errorf("no readiness pipe on fd %d", cliStallReadyFD)
	}
	defer ready.Close()
	fi, err := ready.Stat()
	if err != nil {
		return fmt.Errorf("readiness fd %d: %w", cliStallReadyFD, err)
	}
	if fi.Mode()&os.ModeNamedPipe == 0 {
		return fmt.Errorf("readiness fd %d is not a pipe (mode %v)", cliStallReadyFD, fi.Mode())
	}
	_, err = ready.Write([]byte{1})
	return err
}

// burnCPU spins until this process has used at least d of CPU time.
func burnCPU(d time.Duration) error {
	var sink uint64
	for {
		var ru syscall.Rusage
		if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
			return err
		}
		if time.Duration(ru.Utime.Nano()+ru.Stime.Nano()) >= d {
			cliStallSink = sink
			return nil
		}
		for i := range uint64(1 << 16) {
			sink += i * i
		}
	}
}

// cliStallSink keeps burnCPU's loop from being optimised away.
var cliStallSink uint64

// awaitCLIStallReady reads the stall helper's readiness byte from ready
// until cliStallStartupWatchdog passes. EOF means the helper exited first.
func awaitCLIStallReady(ready *os.File) error {
	if err := ready.SetReadDeadline(time.Now().Add(cliStallStartupWatchdog)); err != nil {
		return err
	}
	var b [1]byte
	_, err := ready.Read(b[:])
	switch {
	case err == nil:
		return nil
	case errors.Is(err, io.EOF):
		return errors.New("stall helper exited before it was ready")
	case errors.Is(err, os.ErrDeadlineExceeded):
		return fmt.Errorf("stall helper not ready after %v", cliStallStartupWatchdog)
	default:
		return err
	}
}

// cliStallHelperOptions sets the environment and returns the step options that run the
// test binary as the stall helper: awaitReady returns once the helper is
// stalled and then calls onReady.
func cliStallHelperOptions(t *testing.T, onReady func()) cliStepOptions {
	t.Helper()
	t.Setenv(cliStallHelperEnv, cliStallHelperMode)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("readiness pipe: %v", err)
	}
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	return cliStepOptions{
		extraFiles: []*os.File{w},
		awaitReady: func() error {
			err := awaitCLIStallReady(r)
			if err == nil && onReady != nil {
				onReady()
			}
			return err
		},
	}
}

// TestRunCLIWithin_StepDeadlineReportsGoroutineDump proves a CLI step killed at
// its deadline reports where it stalled (#2264): runCLIWithin sends the stalled
// process SIGQUIT, and the step's error carries the goroutine dump the Go
// runtime printed, naming the stalled function. A SIGKILL leaves no output,
// and the flake no cause; it also reports the CPU time the CLI used. The
// deadline starts once the child reports itself stalled, so a slow start-up
// cannot deliver SIGQUIT during package init: a start-up wait longer than the
// step limit still leaves the full limit after readiness (#2526).
func TestRunCLIWithin_StepDeadlineReportsGoroutineDump(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("test binary path: %v", err)
	}

	const limit = 2 * time.Second
	// The start-up wait outlasts the step limit: a deadline armed before
	// readiness would fire as soon as awaitReady returns.
	const startupWait = limit + time.Second
	var start time.Time
	_, err = runCLIStep(t, limit, cliStallHelperOptions(t, func() {
		// This sleep is what the test measures: a start-up of known length,
		// not a wait for something to happen.
		time.Sleep(startupWait)
		start = time.Now()
	}), self)
	if start.IsZero() {
		t.Fatalf("stall helper never reported ready: %v", err)
	}
	if got := time.Since(start); got < limit {
		t.Errorf("stalled step returned %v after a %v start-up wait and readiness; want the full %v step budget after readiness",
			got, startupWait, limit)
	}
	if bound := limit + cliWaitDelay + cliStallReapSlack; !start.IsZero() && time.Since(start) > bound {
		t.Errorf("stalled step returned %v after it was ready; want within %v (deadline %v + WaitDelay %v + slack %v)",
			time.Since(start), bound, limit, cliWaitDelay, cliStallReapSlack)
	}
	var stepErr *cliStepTimeoutError
	if !errors.As(err, &stepErr) {
		t.Fatalf("runCLIStep on a stalled CLI = %v, want *cliStepTimeoutError", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("step timeout error %v does not match context.DeadlineExceeded", err)
	}
	// The CPU times come from the reaped child's ProcessState: the helper
	// burned cliStallCPUWork before it stalled, so they cannot both be zero.
	if total := stepErr.user + stepErr.sys; total < cliStallCPUWork {
		t.Errorf("step timeout error reports CPU user %v + sys %v = %v; want at least the %v the child burned",
			stepErr.user, stepErr.sys, total, cliStallCPUWork)
	}
	cpu := fmt.Sprintf("(CPU user %v, sys %v)", stepErr.user.Round(time.Millisecond), stepErr.sys.Round(time.Millisecond))
	for _, want := range []string{cpu, "SIGQUIT", "goroutine dump:", "cliStallHelper"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("step timeout error does not contain %q:\n%v", want, err)
		}
	}
}

// TestRunCLIWithin_StepDeadlineCoversLaunch proves an ordinary CLI step (no
// readiness callback) counts its launch against its deadline (#2526): a
// launch that takes longer than the step limit is cancelled once it ends,
// not given another full step budget after Start.
func TestRunCLIWithin_StepDeadlineCoversLaunch(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("test binary path: %v", err)
	}
	const limit = 2 * time.Second
	const launch = limit + time.Second
	opts := cliStallHelperOptions(t, nil)
	opts.awaitReady = nil
	// This sleep is what the test measures: a launch of known length, not a
	// wait for something to happen.
	opts.beforeStart = func() { time.Sleep(launch) }
	begin := time.Now()
	_, err = runCLIStep(t, limit, opts, self)
	elapsed := time.Since(begin)
	var stepErr *cliStepTimeoutError
	if !errors.As(err, &stepErr) {
		t.Fatalf("runCLIStep after a launch longer than its limit = %v, want *cliStepTimeoutError", err)
	}
	// A deadline armed after Start would let the stalled child run a further
	// full limit: the step would end no sooner than launch + limit.
	if elapsed >= launch+limit {
		t.Errorf("step with a %v launch returned after %v; want before %v (launch + limit): the launch did not count against the %v deadline",
			launch, elapsed, launch+limit, limit)
	}
}

// TestCLIStallHelper_RefusesNonPipeReadiness proves the stall helper cannot
// truncate or write a file (#2526): handed an existing regular file where
// its readiness pipe belongs, as an inherited environment would, it exits
// without stalling and leaves the file's content as it was.
func TestCLIStallHelper_RefusesNonPipeReadiness(t *testing.T) {
	t.Setenv(cliStallHelperEnv, cliStallHelperMode)
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("test binary path: %v", err)
	}
	path := filepath.Join(t.TempDir(), "existing")
	const content = "must survive"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	out, err := runCLIStep(t, cliStallStartupWatchdog, cliStepOptions{extraFiles: []*os.File{f}}, self)
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
		t.Fatalf("stall helper with a regular file on fd %d = %v, want exit status 2; output:\n%s", cliStallReadyFD, err, out)
	}
	if !strings.Contains(out, "is not a pipe") {
		t.Errorf("stall helper output does not name the refused descriptor:\n%s", out)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != content {
		t.Errorf("file after the stall helper ran = %q, %v; want %q unchanged", got, err, content)
	}
}
