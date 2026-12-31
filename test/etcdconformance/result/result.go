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

//go:build etcdconformance

// Package result is the published result of a conformance run: one verdict per
// leg, a leg being one suite run for one Kubernetes minor. The run passes only
// when every expected leg reported a pass.
package result

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/versions"
)

// Verdict is a leg's outcome.
type Verdict string

const (
	// Passed: the suite ran at least one test and none failed.
	Passed Verdict = "passed"
	// Failed: the suite failed, or passed no test.
	Failed Verdict = "failed"
	// Missing: the leg was expected and reported nothing.
	Missing Verdict = "missing"
)

// knownSuites are the suites a run may name.
var knownSuites = []string{"cluster", "storage", "compaction", "linearizability", "integration", "robustness"}

var (
	commitRE = regexp.MustCompile(`^[0-9a-f]{40}$`)
	digestRE = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// Tests counts a leg's tests by outcome.
type Tests struct {
	Passed  int `json:"passed"`
	Failed  int `json:"failed"`
	Skipped int `json:"skipped"`
}

// Leg is one suite's outcome for one Kubernetes minor.
type Leg struct {
	Minor   string  `json:"minor"`
	Suite   string  `json:"suite"`
	Verdict Verdict `json:"verdict"`
	Tests   Tests   `json:"tests"`
}

func (l Leg) name() string { return l.Minor + "/" + l.Suite }

// Report is what a leg writes when it ends: its outcome and what it tested.
// Every field is required, each count included.
type Report struct {
	Leg
	// Commit is the go-qrdb commit the leg tested, ImageDigest the image it
	// ran as and Kubernetes the release tag its minor was pinned to.
	Commit      string `json:"commit"`
	ImageDigest string `json:"image_digest"`
	Kubernetes  string `json:"kubernetes"`
}

// UnmarshalJSON decodes a leg's counts. A count that is absent or null is an
// error, since it would read as zero, and so is a field that is no count.
func (t *Tests) UnmarshalJSON(data []byte) error {
	var counts struct {
		Passed  *int `json:"passed"`
		Failed  *int `json:"failed"`
		Skipped *int `json:"skipped"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&counts); err != nil {
		return fmt.Errorf("tests: %w", err)
	}
	var errs []error
	take := func(name string, n *int) int {
		if n == nil {
			errs = append(errs, fmt.Errorf("tests.%s is missing", name))
			return 0
		}
		return *n
	}
	*t = Tests{Passed: take("passed", counts.Passed), Failed: take("failed", counts.Failed), Skipped: take("skipped", counts.Skipped)}
	return errors.Join(errs...)
}

// ParseReport decodes one leg's report. Build judges what it says.
func ParseReport(data []byte) (Report, error) {
	var raw struct {
		Report
		// Tests shadows the report's counts, to tell absent ones from zeros.
		Tests json.RawMessage `json:"tests"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return Report{}, err
	}
	counts := raw.Tests
	if len(counts) == 0 {
		counts = json.RawMessage("null")
	}
	if err := raw.Report.Tests.UnmarshalJSON(counts); err != nil {
		return Report{}, err
	}
	return raw.Report, nil
}

// check refuses a report of another build than commit, imageDigest and the
// pinned release kubernetes, and one with a negative count.
func (r Report) check(commit, imageDigest, kubernetes string) error {
	var errs []error
	for _, f := range []struct{ name, got, want string }{
		{"commit", r.Commit, commit},
		{"image_digest", r.ImageDigest, imageDigest},
		{"kubernetes", r.Kubernetes, kubernetes},
	} {
		if f.got != f.want {
			errs = append(errs, fmt.Errorf("leg %s tested %s %q, this run tests %q", r.name(), f.name, f.got, f.want))
		}
	}
	for _, c := range []struct {
		name string
		n    int
	}{{"passed", r.Tests.Passed}, {"failed", r.Tests.Failed}, {"skipped", r.Tests.Skipped}} {
		if c.n < 0 {
			errs = append(errs, fmt.Errorf("leg %s: tests.%s is %d", r.name(), c.name, c.n))
		}
	}
	return errors.Join(errs...)
}

// Result is result.json.
type Result struct {
	// Commit is the go-qrdb commit under test, ImageDigest the image it ran as.
	Commit      string `json:"commit"`
	ImageDigest string `json:"image_digest"`
	// Passed is true only when every leg passed.
	Passed bool             `json:"passed"`
	Minors []versions.Entry `json:"minors"`
	Legs   []Leg            `json:"legs"`
}

// ParseSuites splits a comma-separated suite list. It refuses an empty list,
// an unknown suite and a repeated one.
func ParseSuites(list string) ([]string, error) {
	suites := strings.Split(list, ",")
	for i, s := range suites {
		if !slices.Contains(knownSuites, s) {
			return nil, fmt.Errorf("unknown suite %q, want one of %v", s, knownSuites)
		}
		if slices.Contains(suites[:i], s) {
			return nil, fmt.Errorf("suite %q is named twice", s)
		}
	}
	return suites, nil
}

// Build assembles the result of a run that expects every suite for every
// pinned minor. An expected leg absent from reported is Missing. A leg that
// was not expected, reported twice, or that tested another commit, image or
// Kubernetes release is an error: the reports are not this run's.
func Build(commit, imageDigest string, f versions.File, suites []string, reported []Report) (Result, error) {
	var errs []error
	if !commitRE.MatchString(commit) {
		errs = append(errs, fmt.Errorf("commit %q is not a full commit hash", commit))
	}
	if !digestRE.MatchString(imageDigest) {
		errs = append(errs, fmt.Errorf("image digest %q is not sha256:<64 hex digits>", imageDigest))
	}
	if len(f.Minors) == 0 || len(suites) == 0 {
		errs = append(errs, errors.New("no leg is expected"))
	}
	byName := make(map[string]Report, len(reported))
	for _, l := range reported {
		if _, dup := byName[l.name()]; dup {
			errs = append(errs, fmt.Errorf("leg %s is reported twice", l.name()))
		}
		byName[l.name()] = l
	}

	r := Result{Commit: commit, ImageDigest: imageDigest, Passed: true, Minors: f.Minors}
	for _, entry := range f.Minors {
		for _, suite := range suites {
			leg := Leg{Minor: entry.Minor, Suite: suite, Verdict: Missing}
			if got, ok := byName[leg.name()]; ok {
				delete(byName, leg.name())
				if err := got.check(commit, imageDigest, entry.Kubernetes); err != nil {
					errs = append(errs, err)
				}
				leg = got.Leg
				leg.Verdict = verdict(leg)
			}
			r.Passed = r.Passed && leg.Verdict == Passed
			r.Legs = append(r.Legs, leg)
		}
	}
	for _, l := range reported {
		if _, left := byName[l.name()]; left {
			errs = append(errs, fmt.Errorf("leg %s is reported but not expected", l.name()))
			delete(byName, l.name())
		}
	}
	if err := errors.Join(errs...); err != nil {
		return Result{}, err
	}
	return r, nil
}

// verdict is Passed only for a leg that says so and whose counts agree.
func verdict(l Leg) Verdict {
	if l.Verdict == Passed && l.Tests.Passed > 0 && l.Tests.Failed == 0 {
		return Passed
	}
	return Failed
}

// Markdown renders the result for a CI job summary.
func (r Result) Markdown() string {
	var b strings.Builder
	outcome := "FAILED"
	if r.Passed {
		outcome = "passed"
	}
	fmt.Fprintf(&b, "## etcd conformance: %s\n\ngo-qrdb `%s`, image `%s`\n\n", outcome, r.Commit, r.ImageDigest)
	b.WriteString("| Kubernetes | Suite | Verdict | Passed | Failed | Skipped |\n|---|---|---|---|---|---|\n")
	tags := make(map[string]string, len(r.Minors))
	for _, e := range r.Minors {
		tags[e.Minor] = e.Kubernetes
	}
	for _, l := range r.Legs {
		fmt.Fprintf(&b, "| %s | %s | %s | %d | %d | %d |\n",
			tags[l.Minor], l.Suite, l.Verdict, l.Tests.Passed, l.Tests.Failed, l.Tests.Skipped)
	}
	return b.String()
}
