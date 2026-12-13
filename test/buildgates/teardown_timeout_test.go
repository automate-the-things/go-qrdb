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

package buildgates

// The integration teardown is bounded (#2149). A `docker compose down` or
// `docker image rm` against a docker daemon that stops answering never
// returned, and the CI job sat until its job limit cancelled it. Every
// teardown and pre-clean docker call of the integration targets runs under
// the Makefile's int-teardown-run helper, `timeout -k 5
// $(INT_TEARDOWN_TIMEOUT)`, which reports a timeout and still never fails
// the target.

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	// teardownHelperRef is how a recipe calls the bounded-teardown helper.
	teardownHelperRef = "$(int-teardown-run)"
	// teardownTimeoutCall is the timeout the helper runs each command under.
	teardownTimeoutCall = "timeout -k 5 $(INT_TEARDOWN_TIMEOUT)"
	// teardownJobLimit is the integration jobs' timeout-minutes in ci.yml:
	// the bound must fire well before it does.
	teardownJobLimit = 120 * time.Minute
)

// teardownTargets are the Makefile targets whose recipes tear an
// integration stack down or pre-clean one: integration-down (which
// integration-down-% and every integration-test-* stage call), the stages'
// pre-clean `down -v`, the targets ci.yml's "Tear down" steps reach, and
// _integration-server-logs, which a failed stage runs before its
// integration-down.
var teardownTargets = []string{
	"integration-down",
	"integration-test",
	"integration-test-standalone",
	"integration-test-cluster",
	"integration-test-gpu",
	"integration-test-embedding",
	"integration-test-rag-ollama",
	"docker-down-it",
	"_integration-server-logs",
}

var (
	teardownTimeoutDef = regexp.MustCompile(`(?m)^INT_TEARDOWN_TIMEOUT\s*[:?]?=\s*(\S*)\s*$`)
	teardownHelperDef  = regexp.MustCompile(`(?m)^int-teardown-run\s*[:?]?=(.*)$`)
	// teardownDockerCall matches a docker call that removes a stack or an
	// image or dumps a stack's logs, within one shell command, and the
	// volume sweep (scripts/ci-sweep-volumes.sh), whose docker volume calls
	// hang on the same daemon.
	teardownDockerCall = regexp.MustCompile(`docker compose\b[^;&|]*\s(?:down|logs)\b|docker image rm\b|ci-sweep-volumes\.sh\b`)
)

// logicalLines joins a recipe's backslash-continued lines into the shell
// commands make runs.
func logicalLines(recipe []string) []string {
	var out []string
	cur := ""
	for _, l := range recipe {
		l = strings.TrimSpace(l)
		if strings.HasSuffix(l, "\\") {
			cur += strings.TrimSuffix(l, "\\") + " "
			continue
		}
		out = append(out, cur+l)
		cur = ""
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

// teardownProblems returns every way makefile leaves an integration
// teardown docker call unbounded, or lets one fail its target.
func teardownProblems(makefile string) []string {
	var problems []string
	defs := teardownTimeoutDef.FindAllStringSubmatch(makefile, -1)
	if len(defs) != 1 {
		problems = append(problems, "INT_TEARDOWN_TIMEOUT is defined "+strconv.Itoa(len(defs))+" times, not once")
	} else if n, err := strconv.Atoi(defs[0][1]); err != nil || n <= 0 || time.Duration(n)*time.Second >= teardownJobLimit/4 {
		problems = append(problems, "INT_TEARDOWN_TIMEOUT is "+strconv.Quote(defs[0][1])+", not a whole number of seconds well under the integration jobs' "+teardownJobLimit.String()+" limit")
	}
	helper := teardownHelperDef.FindAllStringSubmatch(makefile, -1)
	switch {
	case len(helper) != 1:
		problems = append(problems, "int-teardown-run is defined "+strconv.Itoa(len(helper))+" times, not once")
	default:
		h := helper[0][1]
		for _, want := range []string{teardownTimeoutCall, "-eq 124", "-eq 137", "timed out after $(INT_TEARDOWN_TIMEOUT)s"} {
			if !strings.Contains(h, want) {
				problems = append(problems, "int-teardown-run does not contain "+strconv.Quote(want)+": it must run the command under "+teardownTimeoutCall+" and report a timeout (exit 124 or 137)")
			}
		}
	}
	for _, target := range teardownTargets {
		recipe := makeRecipe(makefile, target)
		if len(recipe) == 0 {
			problems = append(problems, "target "+target+" has no recipe")
			continue
		}
		calls := 0
		for _, line := range logicalLines(recipe) {
			for _, loc := range teardownDockerCall.FindAllStringIndex(line, -1) {
				calls++
				lead := line[:loc[0]]
				for _, sep := range []string{";", "&&", "||", "$$("} {
					if i := strings.LastIndex(lead, sep); i >= 0 {
						lead = lead[i+len(sep):]
					}
				}
				call := strconv.Quote(line[loc[0]:loc[1]])
				if !strings.Contains(lead, teardownHelperRef) && !strings.Contains(lead, teardownTimeoutCall) {
					problems = append(problems, "target "+target+" runs "+call+" without "+teardownHelperRef+" or "+teardownTimeoutCall+" (#2149)")
				}
				if !strings.Contains(line[loc[1]:], "|| true") && !strings.Contains(line[loc[1]:], "; true") {
					problems = append(problems, "target "+target+" runs "+call+" whose failure or timeout can fail the target; teardown keeps `|| true`")
				}
			}
		}
		if calls == 0 {
			problems = append(problems, "target "+target+" has no docker teardown call")
		}
	}
	return problems
}

func readMakefile(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	return string(b)
}

func TestTeardownTimeout(t *testing.T) {
	for _, p := range teardownProblems(readMakefile(t)) {
		t.Error(p)
	}
}

func TestTeardownTimeout_CanFail(t *testing.T) {
	const good = "INT_TEARDOWN_TIMEOUT ?= 300\n" +
		`int-teardown-run = int_td() { timeout -k 5 $(INT_TEARDOWN_TIMEOUT) "$$@"; td_rc=$$?; if [ $$td_rc -eq 124 ] || [ $$td_rc -eq 137 ]; then echo "teardown: $$* timed out after $(INT_TEARDOWN_TIMEOUT)s"; fi; return $$td_rc; }; int_td` + "\n"
	var b strings.Builder
	b.WriteString(good)
	for _, target := range teardownTargets {
		b.WriteString(target + ":\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true\n\n")
	}
	clean := b.String()
	if p := teardownProblems(clean); len(p) != 0 {
		t.Fatalf("a bounded fixture reports %q", p)
	}
	cases := map[string]string{
		"bare down": strings.Replace(clean, "integration-down:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v",
			"integration-down:\n\t@cd x && docker compose -p x down -v", 1),
		"bare image rm": strings.Replace(clean, "integration-test:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true",
			"integration-test:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true\n\t@docker image rm x || true", 1),
		"continued down": strings.Replace(clean, "docker-down-it:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v",
			"docker-down-it:\n\t@out=$$(docker compose -p x \\\n\t\tdown --volumes 2>&1) || true; $(int-teardown-run) docker compose -p y down -v", 1),
		"bare sweep": strings.Replace(clean, "docker-down-it:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true",
			"docker-down-it:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true\n\t@IT_PROJECT=x scripts/ci-sweep-volumes.sh --own || true", 1),
		"bare sweep in loop": strings.Replace(clean, "docker-down-it:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true",
			"docker-down-it:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true\n\t@for f in a; do \\\n\t\tIT_PROJECT=x-$$f scripts/ci-sweep-volumes.sh --own || true; \\\n\tdone", 1),
		"sweep can fail": strings.Replace(clean, "docker-down-it:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true",
			"docker-down-it:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true\n\t@$(int-teardown-run) env IT_PROJECT=x scripts/ci-sweep-volumes.sh --own", 1),
		"bare logs": strings.Replace(clean, "_integration-server-logs:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true",
			"_integration-server-logs:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true\n\t@for s in a; do \\\n\t\tdocker compose -p x logs --tail=200 \"$$s\" || true; \\\n\tdone", 1),
		"failure kept": strings.Replace(clean, "integration-down:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true",
			"integration-down:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v", 1),
		"two definitions": clean + "INT_TEARDOWN_TIMEOUT := 60\n",
		"no timeout":      strings.Replace(clean, "timeout -k 5 $(INT_TEARDOWN_TIMEOUT) ", "", 1),
		"no report":       strings.Replace(clean, "-eq 137", "-eq 1", 1),
		"too long":        strings.Replace(clean, "?= 300", "?= 7200", 1),
		"target gone":     strings.Replace(clean, "integration-test-gpu:", "integration-test-gpu-old:", 1),
	}
	for name, mk := range cases {
		if mk == clean {
			t.Fatalf("%s: the fixture edit did not apply", name)
		}
		if len(teardownProblems(mk)) == 0 {
			t.Errorf("%s: no problem reported", name)
		}
	}
}

// TestTeardownTimeout_MakeRuns proves the behaviour: `make -n` shows the
// bound, and against a docker that never answers integration-down,
// docker-down-it and _integration-server-logs report each timeout and still
// exit 0.
func TestTeardownTimeout_MakeRuns(t *testing.T) {
	if _, err := exec.LookPath("timeout"); err != nil {
		t.Fatalf("coreutils timeout not on PATH: %v", err)
	}
	root := repoRoot(t)
	dry := exec.Command("make", "-n", "integration-down", "INT_PROJECT=gi2155a-probe")
	dry.Dir = root
	out, err := dry.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n integration-down: %v\n%s", err, out)
	}
	if got := strings.Count(string(out), "timeout -k 5 "); got < 2 {
		t.Errorf("make -n integration-down shows %d bounded calls, want both docker calls under timeout -k 5:\n%s", got, out)
	}

	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\nexec sleep 60\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	runs := []struct {
		args []string
		want []string
	}{
		{[]string{"integration-down", "INT_PROJECT=gi2155a-probe"},
			[]string{"teardown: docker compose -p gi2155a-probe down", "teardown: docker image rm"}},
		{[]string{"docker-down-it", "IT_PROJECT=cr2316a-probe", "IT_FEATURES=x"},
			[]string{"-p cr2316a-probe down", "teardown: env IT_PROJECT=cr2316a-probe scripts/ci-sweep-volumes.sh --own",
				"-p cr2316a-probe-x down", "teardown: env IT_PROJECT=cr2316a-probe-x scripts/ci-sweep-volumes.sh --own"}},
		{[]string{"_integration-server-logs", "INT_PROJECT=cr2316a-probe"},
			[]string{"teardown: docker compose -p cr2316a-probe logs --no-color --tail=200 qrdbd ", "teardown: docker compose -p cr2316a-probe logs --no-color --tail=200 qrdbd-shamir "}},
	}
	for _, r := range runs {
		target := r.args[0]
		run := exec.Command("make", append(append([]string{"-s"}, r.args...), "INT_TEARDOWN_TIMEOUT=1")...)
		run.Dir = root
		run.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		start := time.Now()
		out, err := run.CombinedOutput()
		if err != nil {
			t.Errorf("%s against a hung docker failed: %v\n%s", target, err, out)
			continue
		}
		if d := time.Since(start); d > 30*time.Second {
			t.Errorf("%s took %s with INT_TEARDOWN_TIMEOUT=1", target, d)
		}
		for _, want := range r.want {
			ok := false
			for _, l := range strings.Split(string(out), "\n") {
				if strings.Contains(l, want) && strings.HasSuffix(l, "timed out after 1s") {
					ok = true
				}
			}
			if !ok {
				t.Errorf("%s output has no line with %q ... timed out after 1s:\n%s", target, want, out)
			}
		}
	}
}
