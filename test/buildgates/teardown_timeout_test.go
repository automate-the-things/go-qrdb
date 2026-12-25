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
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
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
// integration-down, and ci-image-prune and docker-sweep-stale, ci.yml's
// always() image prune and stale-volume sweep.
var teardownTargets = []string{
	"integration-down",
	"integration-test",
	"integration-test-standalone",
	"integration-test-cluster",
	"integration-test-gpu",
	"integration-test-embedding",
	"integration-test-rag-ollama",
	"docker-down-it",
	"docker-sweep-it",
	"ci-image-prune",
	"docker-sweep-stale",
	"_integration-server-logs",
}

// precleanStages are the teardownTargets whose recipe pre-cleans its
// compose project before the stage starts. Each pre-clean goes through
// int-preclean, which fails the stage on a timeout or a leftover container
// or volume: a pre-clean on `; true` let the stage run unbounded
// `docker compose up` on the daemon that just hung, or on stale volumes.
var precleanStages = []string{
	"integration-test-standalone",
	"integration-test-cluster",
	"integration-test-gpu",
	"integration-test-embedding",
	"integration-test-rag-ollama",
}

const (
	// precleanRef is how a stage recipe calls the pre-clean helper.
	precleanRef = "$(int-preclean)"
	// precleanFailLine is the start of the line int-preclean prints before
	// it fails the stage.
	precleanFailLine = "pre-clean: project "
)

var (
	teardownTimeoutDef = regexp.MustCompile(`(?m)^INT_TEARDOWN_TIMEOUT\s*[:?]?=\s*(\S*)\s*$`)
	teardownHelperDef  = regexp.MustCompile(`(?m)^int-teardown-run\s*[:?]?=(.*)$`)
	precleanHelperDef  = regexp.MustCompile(`(?m)^int-preclean\s*[:?]?=(.*)$`)
	// teardownDockerCall matches a docker call that removes a stack or an
	// image or dumps a stack's logs, within one shell command, and the
	// volume sweep (scripts/ci-sweep-volumes.sh) and the image prune
	// (scripts/ci-image.sh prune), whose docker calls hang on the same daemon.
	teardownDockerCall = regexp.MustCompile(`docker compose\b[^;&|]*\s(?:down|logs)\b|docker image rm\b|ci-sweep-volumes\.sh\b|ci-image\.sh prune\b`)
	// precleanFiles is a stage pre-clean's compose -f files: group 1 is what
	// stands between docker compose and -p.
	precleanFiles = regexp.MustCompile(`\$\(int-preclean\) \S+ docker compose (.*?)-p `)
	// prebuiltLookupDef is integration-image's prebuilt-image lookup.
	prebuiltLookupDef = regexp.MustCompile(`(?m)^it-require-prebuilt\s*[:?]?=(.*)$`)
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

// callLead returns the part of the shell command in line that precedes the
// call at index at: what follows its last ;, &&, || or $$( .
func callLead(line string, at int) string {
	lead := line[:at]
	for _, sep := range []string{";", "&&", "||", "$$("} {
		if i := strings.LastIndex(lead, sep); i >= 0 {
			lead = lead[i+len(sep):]
		}
	}
	return lead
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
	pre := precleanHelperDef.FindAllStringSubmatch(makefile, -1)
	switch {
	case len(pre) != 1:
		problems = append(problems, "int-preclean is defined "+strconv.Itoa(len(pre))+" times, not once")
	default:
		h := pre[0][1]
		for _, want := range []string{"down -v", "ps -a -q", "docker volume ls -q --filter", "label=com.docker.compose.project=", "-eq 124", "-eq 137", precleanFailLine, "stage not started", "return 1"} {
			if !strings.Contains(h, want) {
				problems = append(problems, "int-preclean does not contain "+strconv.Quote(want)+": it must run down -v, ps -a -q and docker volume ls under "+teardownHelperRef+" and fail the stage (return 1) on a timeout or a leftover (#2149)")
			}
		}
		for _, call := range []string{"down -v", "ps -a -q", "docker volume ls"} {
			if i := strings.Index(h, call); i >= 0 && !strings.Contains(callLead(h, i), teardownHelperRef) {
				problems = append(problems, "int-preclean runs "+strconv.Quote(call)+" without "+teardownHelperRef+" (#2149)")
			}
		}
		// The inventory is the captures' stdout only: a docker warning on
		// stderr counted as a leftover failed a clean stage.
		for _, call := range []string{"ps -a -q", "docker volume ls"} {
			i := strings.Index(h, call)
			if i < 0 {
				continue
			}
			capture := h[i:]
			if j := strings.Index(capture, ")"); j >= 0 {
				capture = capture[:j]
			}
			if strings.Contains(capture, "2>") {
				problems = append(problems, "int-preclean's "+strconv.Quote(call)+" capture redirects stderr ("+strconv.Quote(capture)+"): a docker warning would be counted as a leftover; capture stdout only")
			}
		}
	}
	lookup := prebuiltLookupDef.FindAllStringSubmatch(makefile, -1)
	switch {
	case len(lookup) != 1:
		problems = append(problems, "it-require-prebuilt is defined "+strconv.Itoa(len(lookup))+" times, not once")
	default:
		h := lookup[0][1]
		for _, want := range []string{teardownTimeoutCall + " docker image inspect", "-eq 124", "-eq 137", "timed out after $(INT_TEARDOWN_TIMEOUT)s", "exit 1"} {
			if !strings.Contains(h, want) {
				problems = append(problems, "it-require-prebuilt does not contain "+strconv.Quote(want)+": its docker image inspect runs under "+teardownTimeoutCall+" and fails the stage on a timeout (#2149)")
			}
		}
	}
	if down := strings.Join(makeRecipe(makefile, "integration-down"), "\n"); !strings.Contains(down, "docker compose $(INT_COMPOSE_FILES) -p") {
		problems = append(problems, "integration-down does not tear down docker compose $(INT_COMPOSE_FILES): a stage on an overlay leaves the overlay's volumes")
	}
	for _, target := range teardownTargets {
		recipe := makeRecipe(makefile, target)
		if len(recipe) == 0 {
			problems = append(problems, "target "+target+" has no recipe")
			continue
		}
		calls := 0
		stage := slices.Contains(precleanStages, target)
		precleans := 0
		overlay := ""
		var downs []string
		for _, line := range logicalLines(recipe) {
			if stage && strings.Contains(line, precleanRef) {
				precleans++
				calls++
				if m := precleanFiles.FindStringSubmatch(line); m != nil {
					overlay = strings.TrimSpace(m[1])
				}
			}
			if stage && strings.Contains(line+" ", " integration-down ") {
				downs = append(downs, line)
			}
			for _, loc := range teardownDockerCall.FindAllStringIndex(line, -1) {
				calls++
				lead := callLead(line, loc[0])
				call := strconv.Quote(line[loc[0]:loc[1]])
				if stage && strings.HasSuffix(line[loc[0]:loc[1]], "down") {
					problems = append(problems, "stage "+target+" runs "+call+" outside "+precleanRef+": a pre-clean that times out or leaves the project must fail the stage (#2149)")
				}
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
		if stage && overlay != "" {
			for _, d := range downs {
				if !strings.Contains(d, "INT_COMPOSE_FILES='"+overlay+"'") {
					problems = append(problems, "stage "+target+" pre-cleans "+overlay+" but runs integration-down without INT_COMPOSE_FILES='"+overlay+"': the overlay's volumes are left")
				}
			}
			if len(downs) == 0 {
				problems = append(problems, "stage "+target+" pre-cleans "+overlay+" but never runs integration-down")
			}
		}
		if stage && precleans != 1 {
			problems = append(problems, "stage "+target+" pre-cleans through "+precleanRef+" "+strconv.Itoa(precleans)+" times, not once (#2149)")
		}
	}
	return problems
}

// readMakefile returns the text of the repository's Makefile.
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
	const preclean = `int-preclean = int_pc() { p=$$1; shift; $(int-teardown-run) "$$@" down -v; rc=$$?; if [ $$rc -eq 124 ] || [ $$rc -eq 137 ]; then why=t; fi; ` +
		`o=$$($(int-teardown-run) "$$@" ps -a -q); v=$$($(int-teardown-run) docker volume ls -q --filter label=com.docker.compose.project=$$p); ` +
		`if [ -n "$$why$$o$$v" ]; then echo "pre-clean: project $$p is not clean; stage not started"; return 1; fi; }; int_pc` + "\n"
	const lookup = `it-require-prebuilt = timeout -k 5 $(INT_TEARDOWN_TIMEOUT) docker image inspect x >/dev/null 2>&1; rc=$$?; ` +
		`if [ $$rc -eq 124 ] || [ $$rc -eq 137 ]; then echo "timed out after $(INT_TEARDOWN_TIMEOUT)s" >&2; exit 1; fi` + "\n"
	var b strings.Builder
	b.WriteString(good)
	b.WriteString(preclean)
	b.WriteString(lookup)
	for _, target := range teardownTargets {
		switch {
		case target == "integration-test-embedding" || target == "integration-test-rag-ollama":
			b.WriteString(target + ":\n\t@cd x && $(int-preclean) x docker compose $(EMBEDDING_COMPOSE) -p x\n\t@$(MAKE) integration-down INT_COMPOSE_FILES='$(EMBEDDING_COMPOSE)'\n\n")
			continue
		case slices.Contains(precleanStages, target):
			b.WriteString(target + ":\n\t@cd x && $(int-preclean) x docker compose -p x\n\t@$(MAKE) integration-down\n\n")
			continue
		case target == "integration-down":
			b.WriteString(target + ":\n\t@cd x && $(int-teardown-run) docker compose $(INT_COMPOSE_FILES) -p x down -v || true\n\n")
			continue
		}
		b.WriteString(target + ":\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true\n\n")
	}
	clean := b.String()
	if p := teardownProblems(clean); len(p) != 0 {
		t.Fatalf("a bounded fixture reports %q", p)
	}
	cases := map[string]string{
		"bare down": strings.Replace(clean, "integration-down:\n\t@cd x && $(int-teardown-run) docker compose $(INT_COMPOSE_FILES) -p x down -v",
			"integration-down:\n\t@cd x && docker compose $(INT_COMPOSE_FILES) -p x down -v", 1),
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
		"failure kept": strings.Replace(clean, "integration-down:\n\t@cd x && $(int-teardown-run) docker compose $(INT_COMPOSE_FILES) -p x down -v || true",
			"integration-down:\n\t@cd x && $(int-teardown-run) docker compose $(INT_COMPOSE_FILES) -p x down -v", 1),
		"two definitions":   clean + "INT_TEARDOWN_TIMEOUT := 60\n",
		"no timeout":        strings.Replace(clean, "timeout -k 5 $(INT_TEARDOWN_TIMEOUT) ", "", 1),
		"no report":         strings.Replace(clean, "-eq 137", "-eq 1", 1),
		"too long":          strings.Replace(clean, "?= 300", "?= 7200", 1),
		"target gone":       strings.Replace(clean, "integration-test-gpu:", "integration-test-gpu-old:", 1),
		"sweep target gone": strings.Replace(clean, "docker-sweep-it:", "docker-sweep-it-old:", 1),
		"stage pre-clean on ; true": strings.Replace(clean, "integration-test-standalone:\n\t@cd x && $(int-preclean) x docker compose -p x",
			"integration-test-standalone:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v 2>/dev/null; true", 1),
		"stage without pre-clean":     strings.Replace(clean, "integration-test-rag-ollama:\n\t@cd x && $(int-preclean) x docker compose $(EMBEDDING_COMPOSE) -p x\n", "integration-test-rag-ollama:\n", 1),
		"pre-clean passes on timeout": strings.Replace(clean, "return 1;", "return 0;", 1),
		"pre-clean unbounded":         strings.Replace(clean, `$(int-teardown-run) "$$@" down -v`, `"$$@" down -v`, 1),
		"pre-clean keeps volumes":     strings.Replace(clean, "docker volume ls -q --filter", "true", 1),
		"pre-clean twice":             clean + "int-preclean := true\n",
		"pre-clean ps merges stderr":  strings.Replace(clean, `"$$@" ps -a -q)`, `"$$@" ps -a -q 2>&1)`, 1),
		"pre-clean volume ls merges stderr": strings.Replace(clean, "label=com.docker.compose.project=$$p)",
			"label=com.docker.compose.project=$$p 2>&1)", 1),
		"prebuilt lookup unbounded": strings.Replace(clean, "it-require-prebuilt = timeout -k 5 $(INT_TEARDOWN_TIMEOUT) docker image inspect",
			"it-require-prebuilt = docker image inspect", 1),
		"prebuilt lookup twice": clean + "it-require-prebuilt := true\n",
		"overlay left by RAG": strings.Replace(clean, "integration-test-rag-ollama:\n\t@cd x && $(int-preclean) x docker compose $(EMBEDDING_COMPOSE) -p x\n\t@$(MAKE) integration-down INT_COMPOSE_FILES='$(EMBEDDING_COMPOSE)'",
			"integration-test-rag-ollama:\n\t@cd x && $(int-preclean) x docker compose $(EMBEDDING_COMPOSE) -p x\n\t@$(MAKE) integration-down", 1),
		"integration-down ignores overlay": strings.Replace(clean, "docker compose $(INT_COMPOSE_FILES) -p x down -v", "docker compose -p x down -v", 1),
		"bare prune": strings.Replace(clean, "ci-image-prune:\n\t@cd x && $(int-teardown-run) docker compose -p x down -v || true",
			"ci-image-prune:\n\t@scripts/ci-image.sh prune 24 || true", 1),
		"prune target gone":       strings.Replace(clean, "ci-image-prune:", "ci-image-prune-old:", 1),
		"stale sweep target gone": strings.Replace(clean, "docker-sweep-stale:", "docker-sweep-stale-old:", 1),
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

// ciDockerScripts are the docker-calling scripts a ci.yml step runs only
// through their bounded make target.
var ciDockerScripts = []struct{ call, target string }{
	{"ci-sweep-volumes.sh --own", "docker-sweep-it"},
	{"scripts/ci-sweep-volumes.sh", "docker-sweep-stale"},
	{"scripts/ci-image.sh prune", "ci-image-prune"},
}

// sweepOwnProblems returns every ci.yml step that runs
// `ci-sweep-volumes.sh` (with --own or not) or `scripts/ci-image.sh prune`
// itself: their docker calls hang on a daemon that stops answering, so a
// step runs them through make docker-sweep-it (or docker-down-it),
// docker-sweep-stale and ci-image-prune, under the teardown bound.
func sweepOwnProblems(body []byte) []string {
	var wf arm64Workflow
	if err := gocodecyaml.New[arm64Workflow]().Unmarshal(body, &wf); err != nil {
		return []string{"ci.yml: not parseable YAML: " + err.Error()}
	}
	var problems []string
	for name, job := range wf.Jobs {
		for _, st := range job.Steps {
			for _, l := range strings.Split(st.Run, "\n") {
				l = strings.TrimSpace(l)
				if strings.HasPrefix(l, "#") {
					continue
				}
				for _, d := range ciDockerScripts {
					if strings.Contains(l, d.call) {
						problems = append(problems, "ci.yml job "+name+" step "+strconv.Quote(st.Name)+" runs "+strconv.Quote(l)+" unbounded: use make "+d.target+" (#2149)")
					}
				}
			}
		}
	}
	return problems
}

func TestTeardownTimeout_CISweep(t *testing.T) {
	for _, p := range sweepOwnProblems(workflowFiles(t)[ciFile]) {
		t.Error(p)
	}
}

func TestTeardownTimeout_CISweep_CanFail(t *testing.T) {
	body := string(workflowFiles(t)[ciFile])
	if p := sweepOwnProblems([]byte(body)); len(p) != 0 {
		t.Fatalf("ci.yml itself reports %q", p)
	}
	// Each case puts a bare line back in the soak job, whose steps are the
	// last of each kind in ci.yml.
	cases := map[string]struct{ bounded, bare string }{
		"bare --own sweep in the soak teardown": {`make docker-sweep-it IT_PROJECT="$IT_PROJECT"`, "scripts/ci-sweep-volumes.sh --own"},
		"bare image prune in the soak job":      {"run: make ci-image-prune\n", "run: scripts/ci-image.sh prune 24\n"},
		"bare stale sweep in the soak job":      {"run: make docker-sweep-stale\n", "run: scripts/ci-sweep-volumes.sh\n"},
	}
	for name, c := range cases {
		i := strings.LastIndex(body, c.bounded)
		if i < 0 {
			t.Fatalf("%s: ci.yml has no %q", name, c.bounded)
		}
		mutated := body[:i] + c.bare + body[i+len(c.bounded):]
		if len(sweepOwnProblems([]byte(mutated))) == 0 {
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
		{[]string{"docker-sweep-it", "IT_PROJECT=cr2316b-probe"},
			[]string{"teardown: env IT_PROJECT=cr2316b-probe scripts/ci-sweep-volumes.sh --own"}},
		{[]string{"ci-image-prune"}, []string{"teardown: scripts/ci-image.sh prune 24"}},
		{[]string{"docker-sweep-stale"}, []string{"teardown: scripts/ci-sweep-volumes.sh"}},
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

	// A stage's pre-clean fails the stage, fast, when the daemon hangs or the
	// project keeps a container or a volume, and the stage never reaches its
	// compose up. -o integration-image skips the image build the stage
	// needs first: only the recipe runs, against the stub docker.
	stubs := []struct {
		name, script, reason string
		pass                 bool
	}{
		{"hung", "exec sleep 60\n", "(down -v timed out after 1s)", false},
		{"container left", "case \"$*\" in *' ps -a -q'*) echo c1 ;; esac\nexit 0\n", "(containers left: c1)", false},
		{"volume left", "case \"$*\" in *'volume ls'*) echo v1 ;; esac\nexit 0\n", "(volumes left: v1)", false},
		// A docker warning on stderr is no leftover: the pre-clean passes,
		// the stage goes on, and the warning reaches the log.
		{"stderr warning", "echo 'WARNING: config file warning' >&2\nexit 0\n", "", true},
	}
	for _, st := range stubs {
		dir := t.TempDir()
		log := filepath.Join(dir, "docker.log")
		script := "#!/bin/sh\necho \"$*\" >> '" + log + "'\n" + st.script
		if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
		run := exec.Command("make", "-s", "-o", "integration-image", "integration-test-standalone", "INT_PROJECT=cr2316b-probe", "INT_TEARDOWN_TIMEOUT=1")
		run.Dir = root
		run.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
		start := time.Now()
		out, err := run.CombinedOutput()
		if d := time.Since(start); d > 30*time.Second {
			t.Errorf("%s: integration-test-standalone took %s with INT_TEARDOWN_TIMEOUT=1", st.name, d)
		}
		calls, _ := os.ReadFile(log)
		if st.pass {
			if strings.Contains(string(out), precleanFailLine) {
				t.Errorf("%s: the pre-clean failed the stage:\n%s", st.name, out)
			}
			if !strings.Contains(string(calls), "run --rm qrdb-bin") && !strings.Contains(string(calls), " up ") {
				t.Errorf("%s: the stage never got past its pre-clean; docker calls:\n%s", st.name, calls)
			}
			if !strings.Contains(string(out), "WARNING: config file warning") {
				t.Errorf("%s: the docker warning is not in the output:\n%s", st.name, out)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: integration-test-standalone passed its pre-clean:\n%s", st.name, out)
		}
		want := precleanFailLine + "cr2316b-probe is not clean " + st.reason + "; stage not started"
		if !strings.Contains(string(out), want) {
			t.Errorf("%s: output has no %q:\n%s", st.name, want, out)
		}
		for _, c := range strings.Split(string(calls), "\n") {
			if strings.Contains(c, " up ") || strings.Contains(c, " run ") {
				t.Errorf("%s: the stage reached docker %s after a failed pre-clean", st.name, c)
			}
		}
	}
}

// TestTeardownTimeout_PrebuiltLookup proves integration-image's prebuilt
// lookup is bounded: `make -n` shows its docker image inspect under the
// teardown timeout, and against a docker that never answers it fails the
// target, fast, with the timeout line and never tags the image.
func TestTeardownTimeout_PrebuiltLookup(t *testing.T) {
	root := repoRoot(t)
	dry := exec.Command("make", "-n", "integration-image", "IT_PREBUILT=1", "IT_IMAGE=cr2316c-probe", "INT_PROJECT=cr2316c-probe")
	dry.Dir = root
	out, err := dry.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n integration-image: %v\n%s", err, out)
	}
	if !regexp.MustCompile(`timeout -k 5 [0-9]+ docker image inspect`).Match(out) {
		t.Errorf("make -n integration-image IT_PREBUILT=1 shows no docker image inspect under timeout -k 5:\n%s", out)
	}

	dir := t.TempDir()
	log := filepath.Join(dir, "docker.log")
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte("#!/bin/sh\necho \"$*\" >> '"+log+"'\nexec sleep 60\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	run := exec.Command("make", "-s", "integration-image", "IT_PREBUILT=1", "IT_IMAGE=cr2316c-probe", "INT_PROJECT=cr2316c-probe", "INT_TEARDOWN_TIMEOUT=1")
	run.Dir = root
	run.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	start := time.Now()
	out, err = run.CombinedOutput()
	if err == nil {
		t.Errorf("integration-image passed against a hung docker:\n%s", out)
	}
	if d := time.Since(start); d > 30*time.Second {
		t.Errorf("integration-image took %s with INT_TEARDOWN_TIMEOUT=1", d)
	}
	const want = "ERROR: docker image inspect cr2316c-probe timed out after 1s: the docker daemon is not answering"
	if !strings.Contains(string(out), want) {
		t.Errorf("output has no %q:\n%s", want, out)
	}
	calls, _ := os.ReadFile(log)
	for _, c := range strings.Split(string(calls), "\n") {
		if strings.HasPrefix(c, "tag ") {
			t.Errorf("integration-image tagged the image after a timed-out lookup: docker %s", c)
		}
	}
}

// TestTeardownTimeout_OverlayDown proves integration-down tears down the
// compose files a stage passes: the embedding overlay's ollama-data goes.
func TestTeardownTimeout_OverlayDown(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "docker.log")
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte("#!/bin/sh\necho \"$*\" >> '"+log+"'\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	run := exec.Command("make", "-s", "integration-down", "INT_PROJECT=cr2316c-probe", "INT_COMPOSE_FILES=-f docker-compose.yml -f docker-compose.embedding.yml")
	run.Dir = repoRoot(t)
	run.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if out, err := run.CombinedOutput(); err != nil {
		t.Fatalf("integration-down: %v\n%s", err, out)
	}
	calls, _ := os.ReadFile(log)
	ok := false
	for _, c := range strings.Split(string(calls), "\n") {
		if strings.Contains(c, " down ") && strings.Contains(c, "-f docker-compose.embedding.yml") && strings.Contains(c, "-p cr2316c-probe") {
			ok = true
		}
	}
	if !ok {
		t.Errorf("integration-down with the embedding overlay ran no down over docker-compose.embedding.yml; docker calls:\n%s", calls)
	}
}
