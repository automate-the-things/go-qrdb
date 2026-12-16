// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// cliStallHelperEnv makes TestMain run cliStallHelper instead of the tests:
// the test binary re-executed as a CLI that never returns. Its value is the
// path of the file the helper creates once it is ready to stall.
const cliStallHelperEnv = "QRDB_INTEGRATION_CLI_STALL_HELPER"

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

// cliStallHelper burns cliStallCPUWork of CPU, creates the ready file, then
// blocks forever, standing in for a qrdb CLI stalled past its step deadline.
// It is a named function so a goroutine dump names it.
func cliStallHelper(ready string) {
	if err := burnCPU(cliStallCPUWork); err != nil {
		fmt.Fprintln(os.Stderr, "cliStallHelper:", err)
		os.Exit(2)
	}
	if err := os.WriteFile(ready, nil, 0o600); err != nil {
		fmt.Fprintln(os.Stderr, "cliStallHelper:", err)
		os.Exit(2)
	}
	select {}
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

// awaitCLIStallReady polls for the stall helper's ready file until
// cliStallStartupWatchdog passes.
func awaitCLIStallReady(ready string) error {
	watchdog := time.Now().Add(cliStallStartupWatchdog)
	for {
		if _, err := os.Stat(ready); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if time.Now().After(watchdog) {
			return fmt.Errorf("stall helper not ready after %v", cliStallStartupWatchdog)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRunCLIWithin_StepDeadlineReportsGoroutineDump proves a CLI step killed at
// its deadline reports where it stalled (#2264): runCLIWithin sends the stalled
// process SIGQUIT, and the step's error carries the goroutine dump the Go
// runtime printed, naming the stalled function. A SIGKILL leaves no output,
// and the flake no cause; it also reports the CPU time the CLI used. The deadline starts once the child reports itself
// stalled, so a slow start-up cannot deliver SIGQUIT during package init.
func TestRunCLIWithin_StepDeadlineReportsGoroutineDump(t *testing.T) {
	ready := filepath.Join(t.TempDir(), "stalled")
	t.Setenv(cliStallHelperEnv, ready)
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("test binary path: %v", err)
	}

	const limit = 2 * time.Second
	var start time.Time
	_, err = runCLIStep(t, limit, func() error {
		err := awaitCLIStallReady(ready)
		start = time.Now()
		return err
	}, self)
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
