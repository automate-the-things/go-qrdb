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

package result

import (
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/versions"
)

var (
	commit = strings.Repeat("a", 40)
	digest = "sha256:" + strings.Repeat("b", 64)
	suites = []string{"cluster", "storage"}
	pinned = versions.File{Minors: []versions.Entry{
		{Minor: "1.36", Kubernetes: "v1.36.8"}, {Minor: "1.37", Kubernetes: "v1.37.4"},
	}}
)

// green reports a pass for every expected leg.
func green() []Report {
	var reports []Report
	for _, m := range pinned.Minors {
		for _, s := range suites {
			reports = append(reports, Report{
				Leg:    Leg{Minor: m.Minor, Suite: s, Verdict: Passed, Tests: Tests{Passed: 4, Skipped: 1}},
				Commit: commit, ImageDigest: digest, Kubernetes: m.Kubernetes,
			})
		}
	}
	return reports
}

// legsOf returns the reports' legs, which is what the result carries.
func legsOf(reports []Report) []Leg {
	legs := make([]Leg, len(reports))
	for i, r := range reports {
		legs[i] = r.Leg
	}
	return legs
}

func TestResult_FailsOnAnyMissingOrFailedLeg(t *testing.T) {
	r, err := Build(commit, digest, pinned, suites, green())
	if err != nil {
		t.Fatal(err)
	}
	if !r.Passed || !slices.Equal(r.Legs, legsOf(green())) {
		t.Fatalf("every leg passed: Passed = %v, legs %v", r.Passed, r.Legs)
	}

	// Break each leg in turn, each way, and leave the others green.
	breaks := map[string]struct {
		edit func(*Report)
		want Verdict
	}{
		"failed":              {func(l *Report) { l.Verdict = Failed }, Failed},
		"passed with failure": {func(l *Report) { l.Tests.Failed = 1 }, Failed},
		"passed no test":      {func(l *Report) { l.Tests = Tests{Skipped: 5} }, Failed},
		"no verdict":          {func(l *Report) { l.Verdict = "" }, Failed},
		"unknown verdict":     {func(l *Report) { l.Verdict = "ok" }, Failed},
		"missing":             {nil, Missing},
	}
	for name, tc := range breaks {
		for i, leg := range green() {
			t.Run(name+" "+leg.name(), func(t *testing.T) {
				legs := green()
				if tc.edit == nil {
					legs = slices.Delete(legs, i, i+1)
				} else {
					tc.edit(&legs[i])
				}
				r, err := Build(commit, digest, pinned, suites, legs)
				if err != nil {
					t.Fatal(err)
				}
				if r.Passed {
					t.Error("the run passes")
				}
				if got := r.Legs[i]; got.name() != leg.name() || got.Verdict != tc.want {
					t.Errorf("leg %d = %+v, want %s %s", i, got, leg.name(), tc.want)
				}
				if md := r.Markdown(); !strings.Contains(md, "FAILED") || !strings.Contains(md, string(tc.want)) {
					t.Errorf("the summary does not show the failure:\n%s", md)
				}
			})
		}
	}
	if r, err := Build(commit, digest, pinned, suites, nil); err != nil || r.Passed {
		t.Errorf("no leg reported: Passed = %v, err = %v, want a failed result", r.Passed, err)
	}
}

func TestBuild_RefusesReportsThatAreNotThisRuns(t *testing.T) {
	for name, tc := range map[string]struct {
		commit, digest string
		suites         []string
		legs           []Report
		want           string
	}{
		"duplicate leg":  {commit, digest, suites, append(green(), green()[0]), "reported twice"},
		"unexpected leg": {commit, digest, suites, append(green(), Report{Leg: Leg{Minor: "1.35", Suite: "storage"}}), "not expected"},
		"no suites":      {commit, digest, nil, nil, "no leg is expected"},
		"short commit":   {commit[:9], digest, suites, green(), "full commit hash"},
		"image tag":      {commit, "qrdbd:latest", suites, green(), "image digest"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Build(tc.commit, tc.digest, pinned, tc.suites, tc.legs)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Build = %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

func TestParseSuites(t *testing.T) {
	if got, err := ParseSuites("cluster,storage"); err != nil || !slices.Equal(got, suites) {
		t.Errorf("ParseSuites = %v, %v", got, err)
	}
	for _, bad := range []string{"", "cluster,", "cluster,nope", "cluster,cluster"} {
		if got, err := ParseSuites(bad); err == nil {
			t.Errorf("ParseSuites(%q) = %v, want an error", bad, got)
		}
	}
}
