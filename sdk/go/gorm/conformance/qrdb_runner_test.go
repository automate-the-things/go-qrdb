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

//go:build !gormconformance

// This file tests runner.go and needs neither the upstream suite nor qrdb, so
// it is built without the suite's tag. Naming it on the command line keeps
// materialized upstream files out of the build:
//
//	go test -race -count=1 qrdb_runner_test.go
package tests_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// runnerSuite is the suite the runner is pointed at. It follows the harness's
// contract with the runner (see TestMain in qrdb_tests_test.go): it prints
// its allowlist when asked for it, and lists its tests without running
// anything. RUNNER_TEST_CASE selects how the run ends.
const runnerSuite = `package suite

import (
	"flag"
	"fmt"
	"os"
	"testing"
)

var ending = os.Getenv("RUNNER_TEST_CASE")

func TestMain(m *testing.M) {
	if os.Getenv("GORM_QRDB_DUMP_ALLOWLIST") == "1" {
		if os.Getenv("RUNNER_TEST_ALLOWLISTED") == "1" {
			fmt.Println("[{\"test\":\"TestSecond\",\"targets\":[\"node\"],\"retire\":\"2999-01-01T00:00:00Z\"}]")
		} else {
			fmt.Println("[]")
		}
		os.Exit(0)
	}
	flag.Parse()
	code := m.Run()
	if f := flag.Lookup("test.list"); f != nil && f.Value.String() != "" {
		os.Exit(code)
	}
	switch ending {
	case "exit 1":
		os.Exit(1)
	case "panic":
		panic("teardown failed")
	}
	os.Exit(code)
}

func TestFirst(t *testing.T) {}

func TestSecond(t *testing.T) {
	if os.Getenv("RUNNER_TEST_ALLOWLISTED") == "1" {
		t.Error("expected")
	}
}
`

// TestRunnerJudgesHowTheTestProcessEnds runs runner.go against a suite whose
// tests all end as the allowlist says, and varies how its process ends.
func TestRunnerJudgesHowTheTestProcessEnds(t *testing.T) {
	runner := filepath.Join(t.TempDir(), "runner")
	if out, err := exec.Command("go", "build", "-o", runner, "runner.go").CombinedOutput(); err != nil {
		t.Fatalf("build runner.go: %v\n%s", err, out)
	}

	suite := t.TempDir()
	for name, content := range map[string]string{
		"go.mod":          "module example.test/suite\n\ngo 1.24\n",
		"GORM_SUITE.lock": `{"budgets":{"node":{"maxexpected":1}}}`,
		"suite_test.go":   runnerSuite,
	} {
		if err := os.WriteFile(filepath.Join(suite, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	const violation = "test process ended with an error no failed test accounts for"
	for _, tc := range []struct {
		name        string
		ending      string
		allowlisted bool
		want        string // in the summary's list of process failures; empty: the run holds
	}{
		{name: "every test passes"},
		{name: "an allowlisted test fails", allowlisted: true},
		{name: "every test passes and the process exits 1", ending: "exit 1", want: "example.test/suite failed, but none of its tests did"},
		{name: "every test passes and the process panics", ending: "panic", want: "example.test/suite ended outside its tests with panic: teardown failed"},
		{name: "an allowlisted test fails and the process panics", ending: "panic", allowlisted: true, want: "example.test/suite ended outside its tests with panic: teardown failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(runner, "-target=node", "go", "test", "./...")
			cmd.Dir = suite
			cmd.Env = append(os.Environ(), "GOFLAGS=", "GOWORK=off", "RUNNER_TEST_CASE="+tc.ending)
			if tc.allowlisted {
				cmd.Env = append(cmd.Env, "RUNNER_TEST_ALLOWLISTED=1")
			}
			raw, err := cmd.CombinedOutput()
			out := string(raw)
			if !strings.Contains(out, "ran=2") || !strings.Contains(out, "unexpected-fail=0") {
				t.Fatalf("the suite did not run as intended:\n%s", out)
			}
			if tc.want == "" {
				if err != nil || strings.Contains(out, violation) {
					t.Errorf("runner: %v, want success:\n%s", err, out)
				}
				return
			}
			if err == nil {
				t.Errorf("the runner succeeded, want a failure:\n%s", out)
			}
			if !strings.Contains(out, violation) || !strings.Contains(out, tc.want) {
				t.Errorf("the summary does not name %q:\n%s", tc.want, out)
			}
		})
	}
}
