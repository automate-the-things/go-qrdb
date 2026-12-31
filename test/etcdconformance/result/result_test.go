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
func green() []Leg {
	var legs []Leg
	for _, m := range pinned.Names() {
		for _, s := range suites {
			legs = append(legs, Leg{Minor: m, Suite: s, Verdict: Passed, Tests: Tests{Passed: 4, Skipped: 1}})
		}
	}
	return legs
}

func TestResult_FailsOnAnyMissingOrFailedLeg(t *testing.T) {
	r, err := Build(commit, digest, pinned, suites, green())
	if err != nil {
		t.Fatal(err)
	}
	if !r.Passed || !slices.Equal(r.Legs, green()) {
		t.Fatalf("every leg passed: Passed = %v, legs %v", r.Passed, r.Legs)
	}

	// Break each leg in turn, each way, and leave the others green.
	breaks := map[string]struct {
		edit func(*Leg)
		want Verdict
	}{
		"failed":              {func(l *Leg) { l.Verdict = Failed }, Failed},
		"passed with failure": {func(l *Leg) { l.Tests.Failed = 1 }, Failed},
		"passed no test":      {func(l *Leg) { l.Tests = Tests{Skipped: 5} }, Failed},
		"no verdict":          {func(l *Leg) { l.Verdict = "" }, Failed},
		"unknown verdict":     {func(l *Leg) { l.Verdict = "ok" }, Failed},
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
		legs           []Leg
		want           string
	}{
		"duplicate leg":                        {commit, digest, suites, append(green(), green()[0]), "reported twice"},
		"unexpected leg":                       {commit, digest, suites, append(green(), Leg{Minor: "1.35", Suite: "storage"}), "not expected"},
		"no suites":                            {commit, digest, nil, nil, "no leg is expected"},
		"short commit":                         {commit[:9], digest, suites, green(), "full commit hash"},
		"image tag":                            {commit, "qrdbd:latest", suites, green(), "image digest"},
		"no image":                             {commit, "", suites, green(), "image digest"},
		"no image for a suite beside versions": {commit, "", []string{"versions", "cluster"}, nil, "image digest"},
		"versions with an image tag":           {commit, "qrdbd:latest", []string{"versions"}, nil, "image digest"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Build(tc.commit, tc.digest, pinned, tc.suites, tc.legs)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Build = %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

func TestBuild_VersionsSuiteAloneNeedsNoImage(t *testing.T) {
	only, err := ParseSuites("versions")
	if err != nil {
		t.Fatal(err)
	}
	var legs []Leg
	for _, m := range pinned.Names() {
		legs = append(legs, Leg{Minor: m, Suite: "versions", Verdict: Passed, Tests: Tests{Passed: 1}})
	}
	r, err := Build(commit, "", pinned, only, legs)
	if err != nil {
		t.Fatal(err)
	}
	if md := r.Markdown(); !r.Passed || !strings.Contains(md, "no image") {
		t.Errorf("Passed = %v, want a pass whose summary says no image ran:\n%s", r.Passed, md)
	}
	if r, err = Build(commit, "", pinned, only, legs[1:]); err != nil || r.Passed {
		t.Errorf("a versions leg is missing: Passed = %v, err = %v, want a failed result", r.Passed, err)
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
