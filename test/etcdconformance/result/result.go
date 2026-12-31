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

//go:build etcdconformance

// Package result is the published result of a conformance run: one verdict per
// leg, a leg being one suite run for one Kubernetes minor. The run passes only
// when every expected leg reported a pass.
package result

import (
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

// versionsSuite is the check of the pinned versions alone. It boots no image.
const versionsSuite = "versions"

// knownSuites are the suites a run may name.
var knownSuites = []string{versionsSuite, "cluster", "storage", "compaction", "linearizability", "integration", "robustness"}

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

// Result is result.json.
type Result struct {
	// Commit is the go-qrdb commit under test, ImageDigest the image it ran as,
	// empty when the versions suite is the only one.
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
// was not expected, or reported twice, is an error: the reports are not this
// run's. The image digest may be empty only when no suite boots an image.
func Build(commit, imageDigest string, f versions.File, suites []string, reported []Leg) (Result, error) {
	var errs []error
	if !commitRE.MatchString(commit) {
		errs = append(errs, fmt.Errorf("commit %q is not a full commit hash", commit))
	}
	noImage := imageDigest == "" && slices.Equal(suites, []string{versionsSuite})
	if !noImage && !digestRE.MatchString(imageDigest) {
		errs = append(errs, fmt.Errorf("image digest %q is not sha256:<64 hex digits>", imageDigest))
	}
	if len(f.Minors) == 0 || len(suites) == 0 {
		errs = append(errs, errors.New("no leg is expected"))
	}
	byName := make(map[string]Leg, len(reported))
	for _, l := range reported {
		if _, dup := byName[l.name()]; dup {
			errs = append(errs, fmt.Errorf("leg %s is reported twice", l.name()))
		}
		byName[l.name()] = l
	}

	r := Result{Commit: commit, ImageDigest: imageDigest, Passed: true, Minors: f.Minors}
	for _, minor := range f.Names() {
		for _, suite := range suites {
			leg := Leg{Minor: minor, Suite: suite, Verdict: Missing}
			if got, ok := byName[leg.name()]; ok {
				delete(byName, leg.name())
				leg = got
				leg.Verdict = verdict(got)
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
	image := "no image"
	if r.ImageDigest != "" {
		image = "image `" + r.ImageDigest + "`"
	}
	fmt.Fprintf(&b, "## etcd conformance: %s\n\ngo-qrdb `%s`, %s\n\n", outcome, r.Commit, image)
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
