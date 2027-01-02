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

//go:build ignore

// Command runner drives one target of the GORM conformance suite and
// reconciles its results against qrdb_allowlist_test.go's ratchet table,
// exiting non-zero the moment that table stops being an honest description
// of reality.
//
// qrdb_allowlist_test.go's table is ordinary, compiled Go — the type system
// already guarantees it cannot rot into something unparseable. What it does
// NOT guarantee is that it stays TRUE: an entry can keep excusing a test
// that was fixed months ago, silently, forever, exactly like a stale
// t.Skip would. This program is what turns the table from a skip list into
// a ratchet, by rerunning it against `go test -json` reality every time and
// failing loudly on four kinds of drift:
//
//  1. A test not in the allowlist failed — an unexpected (real) failure.
//  2. A test in the allowlist for this target PASSED — the entry is now a
//     lie; the run fails until it is deleted from qrdb_allowlist_test.go.
//  3. An allowlist entry (for this target) is past its Retire date —
//     regardless of whether the test still fails. An entry is a promise to
//     come back and look, not a permanent exemption.
//  4. This target's entry count exceeds GORM_SUITE.lock's budgets.<target>.
//     maxexpected — the budget is edited downward only, so growth here can
//     only mean someone raised the ceiling instead of fixing tests, which
//     is exactly the code-review-visible diff the budget exists to force.
//
// A fifth, closely related check is also enforced though not explicitly one
// of the four above: an allowlist entry (for this target) whose Test name
// never appeared in the run at all (renamed, deleted upstream, or a typo)
// is reported and treated the same as a stale pass — an entry matching
// nothing is just as much a lie as one matching a test that now passes.
//
// The run also fails when the test process ends with an error that no failed
// test accounts for: a TestMain that exits non-zero after every test passed,
// a panic between tests, a package that does not build. The allowlist excuses
// tests, never the process they run in.
//
// Usage (see the Makefile's conformance-test-gorm-* targets), with the test
// command to reconcile after the flags:
//
//	go run runner.go -target=node go test -tags "$(GORM_TAGS)" -timeout 20m ./...
//
// The command stands in the recipe, not here, so that a reader of the recipe
// sees which tests it runs. This program adds the flags each step needs.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const targetEnvVar = "GORM_QRDB_TARGET"
const dumpAllowlistEnvVar = "GORM_QRDB_DUMP_ALLOWLIST"

// expectedFailure mirrors qrdb_allowlist_test.go's type of the same name.
// It cannot import that type directly — qrdb_allowlist_test.go lives in a
// _test.go file, which is invisible to any program outside `go test` — so
// this is deliberately kept in exact field-for-field sync with the JSON
// dumpAllowlistAndExit produces from the real, compiled table.
type expectedFailure struct {
	Test      string    `json:"test"`
	Targets   []string  `json:"targets"`
	Reason    string    `json:"reason"`
	Issue     string    `json:"issue"`
	Retire    time.Time `json:"retire"`
	AbortsRun bool      `json:"aborts_run"`
	Unstable  bool      `json:"unstable"`
}

// lockFile is the subset of GORM_SUITE.lock this program reads.
type lockFile struct {
	Budgets map[string]struct {
		MaxExpected int `json:"maxexpected"`
	} `json:"budgets"`
}

// testEvent is one line of `go test -json` output.
type testEvent struct {
	Action  string `json:"Action"`
	Test    string `json:"Test"`
	Package string `json:"Package"`
	Output  string `json:"Output"`
}

func main() {
	target := flag.String("target", "", "qrdb target: node, mysql, or pgsql")
	flag.Parse()
	suite := flag.Args()

	if *target != "node" && *target != "mysql" && *target != "pgsql" {
		fatalf("-target must be one of node, mysql, pgsql (got %q)", *target)
	}
	if len(suite) < 3 || suite[0] != "go" || suite[1] != "test" {
		fatalf("the go test command to reconcile must follow the flags (got %q)", suite)
	}

	moduleDir, err := os.Getwd()
	if err != nil {
		fatalf("Getwd: %v", err)
	}

	lock, err := loadLock(filepath.Join(moduleDir, "GORM_SUITE.lock"))
	if err != nil {
		fatalf("load GORM_SUITE.lock: %v", err)
	}
	budget, ok := lock.Budgets[*target]
	if !ok {
		fatalf("GORM_SUITE.lock: budgets has no entry for target %q", *target)
	}

	allEntries, err := dumpAllowlist(suite)
	if err != nil {
		fatalf("dump allowlist: %v", err)
	}
	entries := forTarget(allEntries, *target)

	declared, err := listTests(suite, *target)
	if err != nil {
		fatalf("list tests: %v", err)
	}

	outcomes, _, processFailures, err := runTests(suite, *target, abortingTests(entries))
	if err != nil {
		fatalf("run tests: %v", err)
	}

	report := reconcile(*target, entries, outcomes, declared, budget.MaxExpected)
	report.ProcessFailures = processFailures

	if err := writeSummary(moduleDir, report); err != nil {
		fatalf("write summary: %v", err)
	}

	printSummary(report)

	if report.hasViolations() {
		os.Exit(1)
	}
}

func fatalf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "runner: FATAL: "+format+"\n", args...)
	os.Exit(1)
}

func loadLock(path string) (*lockFile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var lock lockFile
	if err := json.Unmarshal(data, &lock); err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}
	return &lock, nil
}

// goTest returns the suite's `go test` command with flags added.
func goTest(suite []string, flags ...string) *exec.Cmd {
	args := append([]string{"test"}, flags...)
	return exec.Command(suite[0], append(args, suite[2:]...)...)
}

// dumpAllowlist execs the gormconformance test binary with
// GORM_QRDB_DUMP_ALLOWLIST=1 and parses the JSON array it prints — the
// compiled table in qrdb_allowlist_test.go, read out of the one process
// that can actually see it. See TestMain's dumpAllowlistAndExit.
//
// It runs with `go test -json` (not plain `go test`) specifically so the
// test binary's raw stdout is guaranteed to reach this process: without
// -json, `go test` only echoes a passing test binary's stdout in verbose
// mode, and dumpAllowlistAndExit exits 0 (a "pass") before any Test*
// function — let alone -v's "=== RUN" machinery — ever runs.
func dumpAllowlist(suite []string) ([]expectedFailure, error) {
	cmd := goTest(suite, "-json", "-count=1")
	cmd.Env = append(os.Environ(), dumpAllowlistEnvVar+"=1")
	out, err := cmd.Output()
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("go test (dump allowlist): %w\n%s", err, exitErr.Stderr)
		}
		return nil, fmt.Errorf("go test (dump allowlist): %w", err)
	}

	// Every "output" event's Output field is a raw line the test binary
	// wrote to its own stdout; TestMain writes nothing else before
	// dumpAllowlistAndExit's single json.Encoder.Encode call, so
	// concatenating them reconstructs exactly that one JSON array.
	var raw strings.Builder
	dec := json.NewDecoder(strings.NewReader(string(out)))
	for dec.More() {
		var ev testEvent
		if err := dec.Decode(&ev); err != nil {
			return nil, fmt.Errorf("decode go test -json output: %w", err)
		}
		if ev.Action == "output" {
			raw.WriteString(ev.Output)
		}
	}

	// json.NewDecoder (not json.Unmarshal) deliberately: `go test`'s own
	// test2json wrapper appends a trailing "output" event of its own
	// (the "PASS\nok  \tpkg\t0.01s\n" summary line) after the test
	// binary's real output, and a Decoder stops at the first complete
	// JSON value instead of demanding the whole buffer be exactly one.
	var entries []expectedFailure
	if err := json.NewDecoder(strings.NewReader(raw.String())).Decode(&entries); err != nil {
		return nil, fmt.Errorf("parse allowlist JSON: %w\nraw output:\n%s", err, out)
	}
	return entries, nil
}

// listTests returns every top-level Test the suite declares, by asking the
// test binary rather than inferring it from a run.
//
// It is what makes the difference between "this entry names a test that no
// longer exists" and "this entry names a test the run never reached"
// observable at all. Without it, a run truncated by a panic reports every
// test after the panic as a missing entry, which reads as 35 stale entries
// when the truth is one aborted process.
func listTests(suite []string, target string) (map[string]struct{}, error) {
	cmd := goTest(suite, "-list", ".*")
	cmd.Env = append(os.Environ(), targetEnvVar+"="+target)
	cmd.Stderr = os.Stderr

	out, err := cmd.Output()
	if err != nil {
		// go test sends the test binary's own diagnostics to stdout, so the
		// cause of a server that did not start is in out, not in stderr.
		return nil, fmt.Errorf("go test -list: %w\n%s", err, out)
	}

	names := make(map[string]struct{})
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "Test") && !strings.Contains(line, " ") {
			names[line] = struct{}{}
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("go test -list reported no tests")
	}
	return names, nil
}

// abortingTests returns the names of the entries marked AbortsRun, which the
// runner excludes from the run with `go test -skip`. See the AbortsRun
// field's doc comment in qrdb_allowlist_test.go: one of these stops the test
// process from finishing, so leaving them in means measuring a prefix of the
// suite and reporting it as the whole.
func abortingTests(entries []expectedFailure) []string {
	var names []string
	for _, e := range entries {
		if e.AbortsRun {
			names = append(names, e.Test)
		}
	}
	sort.Strings(names)
	return names
}

// forTarget returns the entries whose Targets include target.
func forTarget(entries []expectedFailure, target string) []expectedFailure {
	var out []expectedFailure
	for _, e := range entries {
		for _, t := range e.Targets {
			if t == target {
				out = append(out, e)
				break
			}
		}
	}
	return out
}

// outcome is the terminal action (pass/fail/skip) most recently observed
// for a single go test -json Test name.
type outcome struct {
	Test   string
	Action string // "pass", "fail", or "skip"
}

// runTests execs the suite's `go test` with -json and
// GORM_QRDB_TARGET=target and streams its output, returning the terminal
// outcome of every TOP-LEVEL Test (no "/" in the name) it reported, and the
// failures of the process itself (see processFailures). Output is streamed
// rather than buffered whole so a hung test still surfaces partial progress
// if the run is killed externally.
func runTests(suite []string, target string, exclude []string) (map[string]outcome, string, []string, error) {
	args := []string{"-json", "-count=1"}
	if len(exclude) > 0 {
		args = append(args, "-skip", "^("+strings.Join(exclude, "|")+")$")
	}

	cmd := goTest(suite, args...)
	cmd.Env = append(os.Environ(), targetEnvVar+"="+target)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, "", nil, fmt.Errorf("StdoutPipe: %w", err)
	}
	cmd.Stderr = os.Stderr // qrdbd subprocess logs (wire targets) and go test's own diagnostics

	if err := cmd.Start(); err != nil {
		return nil, "", nil, fmt.Errorf("start: %w", err)
	}

	// started holds tests that have begun but not yet reported a terminal
	// action. A panic kills the process mid-test, so anything left here at
	// the end names the test that aborted the run -- and every test after it
	// went unreported. Tracking it is what lets the reconciliation say the
	// run was TRUNCATED rather than silently presenting a partial result as
	// a complete one.
	started := make(map[string]struct{})
	// logs holds what each unfinished top-level test and its subtests have
	// printed, and under "" what the test binary printed outside any test. A
	// failure prints its log, so the run itself says why it is red.
	logs := make(map[string]*strings.Builder)
	outcomes := make(map[string]outcome)
	packages := make(map[string]*packageResult)
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024) // a few upstream tests log large SQL statements
	for scanner.Scan() {
		var ev testEvent
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			continue // a non-JSON line (should not happen with -json, but never fatal here)
		}
		top, _, isSubtest := strings.Cut(ev.Test, "/")
		if packages[ev.Package] == nil {
			packages[ev.Package] = &packageResult{}
		}
		packages[ev.Package].observe(ev)
		if ev.Action == "output" {
			if logs[top] == nil {
				logs[top] = &strings.Builder{}
			}
			logs[top].WriteString(ev.Output)
			continue
		}
		if top == "" || isSubtest {
			continue // top-level only — see runTests' doc comment
		}
		if ev.Action == "fail" && logs[top] != nil {
			fmt.Fprintf(os.Stderr, "\n--- output of %s ---\n%s", top, logs[top])
		}
		switch ev.Action {
		case "run":
			started[ev.Test] = struct{}{}
		case "pass", "fail", "skip":
			outcomes[ev.Test] = outcome{Test: ev.Test, Action: ev.Action}
			delete(started, ev.Test)
			delete(logs, ev.Test)
		}
	}
	if err := scanner.Err(); err != nil {
		cmd.Wait()
		return nil, "", nil, fmt.Errorf("scan output: %w", err)
	}

	// go test itself exits non-zero whenever any test failed, which is
	// routine for an allowlisted test and for the reconciliation to judge.
	// processFailures keeps the errors no failed test accounts for.
	failures := processFailures(packages, cmd.Wait())

	if (len(outcomes) == 0 || len(failures) > 0) && logs[""] != nil {
		fmt.Fprintf(os.Stderr, "\noutput of the test binary outside any test:\n%s", logs[""])
	}

	abortedOn := ""
	for name := range started {
		abortedOn = name // at most one: the process died inside it
	}

	return outcomes, abortedOn, failures, nil
}

// failedTestsExit is the exit status of a go test command whose tests failed.
// A command that go test could not carry out ends with another one.
const failedTestsExit = 1

// packageResult is what one package's test process reported about itself.
type packageResult struct {
	failed     bool   // the package as a whole failed
	testFailed bool   // one of its top-level tests failed
	panicked   string // the first line of a panic outside any test
}

// observe takes in one event of the package's run.
func (p *packageResult) observe(ev testEvent) {
	switch {
	case ev.Action == "fail" && ev.Test == "":
		p.failed = true
	case ev.Action == "fail" && !strings.Contains(ev.Test, "/"):
		p.testFailed = true
	case ev.Action == "output" && ev.Test == "" && p.panicked == "":
		if strings.HasPrefix(ev.Output, "panic: ") || strings.HasPrefix(ev.Output, "fatal error: ") {
			p.panicked = strings.TrimSpace(ev.Output)
		}
	}
}

// processFailures describes every way the run ended with an error that no
// failed test accounts for: a package that panicked outside its tests or
// failed although none of them did, and a go test command that ended with an
// error none of its packages reported. waitErr is what waiting for that
// command returned. go test does not report the exit status of a test
// process, so one that has a failed test and also exits non-zero of its own
// accord looks like the failed test alone.
func processFailures(packages map[string]*packageResult, waitErr error) []string {
	var out []string
	packageFailed := false
	for name, p := range packages {
		if !p.failed {
			continue
		}
		packageFailed = true
		switch {
		case p.panicked != "":
			out = append(out, fmt.Sprintf("%s ended outside its tests with %s", name, p.panicked))
		case !p.testFailed:
			out = append(out, fmt.Sprintf("%s failed, but none of its tests did", name))
		}
	}
	sort.Strings(out)

	if waitErr != nil {
		var exitErr *exec.ExitError
		if !errors.As(waitErr, &exitErr) || exitErr.ExitCode() != failedTestsExit || !packageFailed {
			out = append(out, fmt.Sprintf("go test: %v", waitErr))
		}
	}
	return out
}

// report is the reconciliation result for one target.
type report struct {
	Target         string    `json:"target"`
	GeneratedAt    time.Time `json:"generated_at"`
	Ran            int       `json:"ran"`
	Passed         int       `json:"passed"`
	ExpectedFail   int       `json:"expected_fail"`
	UnexpectedFail int       `json:"unexpected_fail"`
	Skipped        int       `json:"skipped"`
	StaleCount     int       `json:"stale"`
	Unstable       int       `json:"unstable_passed"`
	AbortSkipped   int       `json:"abort_skipped"`
	// Unmeasured names every declared test that produced no terminal outcome
	// and was not deliberately excluded. A non-empty list means the run ended
	// early, so every count above describes a prefix of the suite.
	Unmeasured     []string `json:"unmeasured,omitempty"`
	BudgetMax      int      `json:"budget_max"`
	BudgetUsed     int      `json:"budget_used"`
	BudgetExceeded bool     `json:"budget_exceeded"`

	UnexpectedFailures []string `json:"unexpected_failures,omitempty"`
	StalePasses        []string `json:"stale_passes,omitempty"`
	StaleNotObserved   []string `json:"stale_not_observed,omitempty"`
	ExpiredRetire      []string `json:"expired_retire,omitempty"`
	// ProcessFailures names the errors the test process ended with that no
	// failed test accounts for; see processFailures.
	ProcessFailures []string `json:"process_failures,omitempty"`
}

func (r report) hasViolations() bool {
	// A truncated run is a violation in its own right. Its counts describe a
	// prefix of the suite, so passing it would be reporting coverage the run
	// did not have -- the failure mode the Panics field exists to prevent,
	// reappearing for a test not yet marked with it.
	return r.UnexpectedFail > 0 || r.StaleCount > 0 || len(r.ExpiredRetire) > 0 ||
		r.BudgetExceeded || len(r.Unmeasured) > 0 || len(r.ProcessFailures) > 0
}

func reconcile(target string, entries []expectedFailure, outcomes map[string]outcome, declared map[string]struct{}, maxExpected int) report {
	allowed := make(map[string]expectedFailure, len(entries))
	for _, e := range entries {
		allowed[e.Test] = e
	}

	r := report{
		Target:      target,
		GeneratedAt: time.Now().UTC(),
		BudgetMax:   maxExpected,
		BudgetUsed:  len(entries),
	}
	r.BudgetExceeded = len(entries) > maxExpected

	// A test excluded from the run because it aborts the process can be
	// neither a stale pass nor a missing entry: it did not run. It is
	// counted and printed on its own line instead.
	skipped := make(map[string]struct{})
	for _, e := range entries {
		if e.AbortsRun {
			skipped[e.Test] = struct{}{}
		}
	}
	r.AbortSkipped = len(skipped)

	seen := make(map[string]struct{}, len(entries))
	for name, oc := range outcomes {
		r.Ran++
		switch oc.Action {
		case "skip":
			r.Skipped++
		case "pass":
			// An Unstable entry passing is not evidence that it is fixed --
			// see the field's doc comment -- so it is counted as a pass and
			// left in place rather than reported stale.
			if entry, ok := allowed[name]; ok && !entry.Unstable {
				r.StalePasses = append(r.StalePasses, name)
				seen[name] = struct{}{}
			} else {
				if ok {
					r.Unstable++
					seen[name] = struct{}{}
				}
				r.Passed++
			}
		case "fail":
			if _, isAllowed := allowed[name]; isAllowed {
				r.ExpectedFail++
				seen[name] = struct{}{}
			} else {
				r.UnexpectedFailures = append(r.UnexpectedFailures, name)
			}
		}
	}

	// A declared test with no terminal outcome, that was not deliberately
	// excluded, was never measured -- the run ended before reaching it.
	for name := range declared {
		if _, ok := outcomes[name]; ok {
			continue
		}
		if _, excluded := skipped[name]; excluded {
			continue
		}
		r.Unmeasured = append(r.Unmeasured, name)
	}

	now := time.Now()
	for _, e := range entries {
		if _, ok := seen[e.Test]; !ok && !e.AbortsRun {
			// "Not observed" now means exactly one thing: the suite does not
			// declare this test at all. A test that exists but went
			// unmeasured is reported as truncation instead, above.
			if _, exists := declared[e.Test]; !exists {
				r.StaleNotObserved = append(r.StaleNotObserved, e.Test)
			}
		}
		if !e.Retire.After(now) {
			r.ExpiredRetire = append(r.ExpiredRetire, fmt.Sprintf("%s (retired %s)", e.Test, e.Retire.Format("2006-01-02")))
		}
	}

	sort.Strings(r.Unmeasured)
	sort.Strings(r.UnexpectedFailures)
	sort.Strings(r.StalePasses)
	sort.Strings(r.StaleNotObserved)
	sort.Strings(r.ExpiredRetire)

	r.UnexpectedFail = len(r.UnexpectedFailures)
	r.StaleCount = len(r.StalePasses) + len(r.StaleNotObserved)

	return r
}

func writeSummary(moduleDir string, r report) error {
	dir := filepath.Join(moduleDir, "coverage")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(dir, fmt.Sprintf("gorm-conformance-%s.json", r.Target))
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

func printSummary(r report) {
	w := os.Stdout
	fmt.Fprintf(w, "\ngorm-conformance[%s]: ran=%d passed=%d expected-fail=%d unexpected-fail=%d skipped=%d abort-skipped=%d unstable-passed=%d stale=%d budget=%d/%d\n",
		r.Target, r.Ran, r.Passed, r.ExpectedFail, r.UnexpectedFail, r.Skipped, r.AbortSkipped, r.Unstable, r.StaleCount, r.BudgetUsed, r.BudgetMax)

	if len(r.Unmeasured) > 0 {
		fmt.Fprintf(w, "  RUN TRUNCATED: %d declared tests produced no result, so every count above\n", len(r.Unmeasured))
		fmt.Fprintf(w, "    describes a PREFIX of the suite. A test that aborts the process rather than\n")
		fmt.Fprintf(w, "    failing must be marked AbortsRun: true in qrdb_allowlist_test.go.\n")
		printList(w, "unmeasured", r.Unmeasured)
	}

	printList(w, "unexpected failures (not in allowlist)", r.UnexpectedFailures)
	printList(w, "stale allowlist entries now PASSING (remove from qrdb_allowlist_test.go)", r.StalePasses)
	printList(w, "stale allowlist entries matching no observed test (renamed/removed upstream?)", r.StaleNotObserved)
	printList(w, "allowlist entries past their Retire date", r.ExpiredRetire)
	printList(w, "test process ended with an error no failed test accounts for", r.ProcessFailures)

	if r.BudgetExceeded {
		fmt.Fprintf(w, "  budget exceeded: %d allowlist entries for %s, GORM_SUITE.lock allows %d\n", r.BudgetUsed, r.Target, r.BudgetMax)
	}

	if r.hasViolations() {
		fmt.Fprintln(w, "\ngorm-conformance: RATCHET VIOLATION — see above")
	} else {
		fmt.Fprintln(w, "\ngorm-conformance: ratchet holds (this does not mean the suite is green — see expected-fail count)")
	}
}

func printList(w io.Writer, label string, items []string) {
	if len(items) == 0 {
		return
	}
	fmt.Fprintf(w, "  %s (%d):\n", label, len(items))
	for _, item := range items {
		fmt.Fprintf(w, "    - %s\n", item)
	}
}
