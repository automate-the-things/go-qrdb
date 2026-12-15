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
	"os"
	"strings"
	"testing"
	"time"
)

// cliStallHelperEnv makes TestMain run cliStallHelper instead of the tests:
// the test binary re-executed as a CLI that never returns.
const cliStallHelperEnv = "QRDB_INTEGRATION_CLI_STALL_HELPER"

// cliStallHelper blocks forever, standing in for a qrdb CLI stalled past its
// step deadline. It is a named function so a goroutine dump names it.
func cliStallHelper() {
	select {}
}

// TestRunCLIWithin_StepDeadlineReportsGoroutineDump proves a CLI step killed at
// its deadline reports where it stalled (#2264): runCLIWithin sends the stalled
// process SIGQUIT, and the step's error carries the goroutine dump the Go
// runtime printed, naming the stalled function. A SIGKILL leaves no output,
// and the flake no cause.
func TestRunCLIWithin_StepDeadlineReportsGoroutineDump(t *testing.T) {
	t.Setenv(cliStallHelperEnv, "1")
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("test binary path: %v", err)
	}

	start := time.Now()
	_, err = runCLIWithin(t, 2*time.Second, self)
	if elapsed := time.Since(start); elapsed > 2*time.Second+cliWaitDelay {
		t.Errorf("stalled step returned %v after its 2s deadline; want within WaitDelay %v", elapsed, cliWaitDelay)
	}
	var stepErr *cliStepTimeoutError
	if !errors.As(err, &stepErr) {
		t.Fatalf("runCLIWithin on a stalled CLI = %v, want *cliStepTimeoutError", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("step timeout error %v does not match context.DeadlineExceeded", err)
	}
	for _, want := range []string{"SIGQUIT", "goroutine dump:", "cliStallHelper"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("step timeout error does not contain %q:\n%v", want, err)
		}
	}
}
