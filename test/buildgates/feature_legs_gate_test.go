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

// #2418: a feature whose suite one CI job cannot run in about 6.5 minutes of
// go test is split by test name into legs: the Makefile's IT_LEGS_<feature>
// names them and IT_LEG_<feature>_<leg> lists each one's Test functions, and
// every split feature also has the leg rest, which runs every test of the
// feature no other leg lists. A matrix entry lists a leg as <feature>:<leg>,
// and integration-test-features runs it under the compose project
// <IT_PROJECT>-<feature>-<leg>.
//
// The legs must partition their feature, as go test selects it: each test in
// exactly one leg's -run, so none runs twice and none, a new one included,
// falls through. A leg that lists a test its feature does not have (renamed,
// moved) is refused, so a list cannot go stale and hand its test to rest
// unnoticed. feature_jobs_gate_test.go holds CI to one entry per leg, the
// rest leg included, and refuses a split feature listed whole.

import (
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	// featureLegSep joins a split feature and a leg in a matrix entry.
	featureLegSep = ":"
	// featureRestLeg is the leg that runs every test no other leg lists.
	featureRestLeg = "rest"
)

// featureLegBase is the feature of tok, a feature or <feature>:<leg>.
func featureLegBase(tok string) string {
	base, _, _ := strings.Cut(tok, featureLegSep)
	return base
}

// featureLegProject is the compose project suffix, and the matrix group of a
// one-leg entry, that tok runs under: <feature>-<leg> for a leg.
func featureLegProject(tok string) string {
	return strings.ReplaceAll(tok, featureLegSep, "-")
}

// featureUnits is what the matrices must list, each in exactly one entry:
// every feature of want, a split one as its legs.
func featureUnits(want []string, legs map[string][]string) []string {
	units := make([]string, 0, len(want))
	for _, f := range want {
		if l := legs[f]; len(l) > 0 {
			units = append(units, l...)
			continue
		}
		units = append(units, f)
	}
	return units
}

// featureUnitProjects is featureLegProject of each unit.
func featureUnitProjects(units []string) []string {
	out := make([]string, 0, len(units))
	for _, u := range units {
		out = append(out, featureLegProject(u))
	}
	return out
}

// featureSplitProblem is the problem with job listing tok when tok is a split
// feature listed whole or a leg the Makefile does not define, else "".
func featureSplitProblem(job, tok string, legs map[string][]string) string {
	if l := legs[tok]; len(l) > 0 {
		return job + " runs " + tok + " whole, which the Makefile splits into the legs " + strings.Join(l, " ") +
			"; fix: list each of its legs in one entry in its place (make -s print-integration-legs)"
	}
	if base := featureLegBase(tok); base != tok && !slices.Contains(legs[base], tok) {
		return job + " lists " + strconv.Quote(tok) + ", which `make -s print-integration-legs` does not print" +
			"; fix: delete it, or name the leg in the Makefile's IT_LEGS_" + strings.ReplaceAll(base, "-", "_")
	}
	return ""
}

// makefileLegs reads `make -s print-integration-legs`: each split feature's
// legs in order, and the tests each leg lists (a named leg's IT_LEG_ list,
// the rest leg's remainder).
func makefileLegs(t *testing.T, root string) (legs, lists map[string][]string) {
	t.Helper()
	legs, lists = map[string][]string{}, map[string][]string{}
	out := makeOutput(t, root, "print-integration-legs")
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		tok := fields[0]
		base := featureLegBase(tok)
		if base == tok {
			t.Fatalf("make -s print-integration-legs printed %q; want <feature>%s<leg> first", line, featureLegSep)
		}
		if _, dup := lists[tok]; dup {
			t.Fatalf("make -s print-integration-legs printed the leg %s twice", tok)
		}
		legs[base] = append(legs[base], tok)
		lists[tok] = fields[1:]
	}
	return legs, lists
}

// featureRunPattern is the -run selection of a go test command a feature
// target prints under make -n.
var featureRunPattern = regexp.MustCompile(`-run '\^\(([^)']*)\)\$'`)

// featureLegRun is the tests `make integration-test-feature` selects for the
// leg tok: the -run alternation of the go test command make -n prints.
func featureLegRun(t *testing.T, root, tok string) []string {
	t.Helper()
	f, l, _ := strings.Cut(tok, featureLegSep)
	out := makeOutput(t, root, "-n", "integration-test-feature", "FEATURE="+f, "IT_LEG="+l)
	m := featureRunPattern.FindAllStringSubmatch(out, -1)
	if len(m) != 1 {
		t.Fatalf("make -n integration-test-feature FEATURE=%s IT_LEG=%s printed %d -run selections, want 1:\n%s", f, l, len(m), out)
	}
	if m[0][1] == "" {
		return nil
	}
	return strings.Split(m[0][1], "|")
}

// featureTests is each feature's Test functions, read from features.mk and
// the test files, independently of the Makefile's own selection.
func featureTests(t *testing.T, root string, features []string) map[string][]string {
	t.Helper()
	files, _ := featureMapping(t, root)
	funcs := nonDockerTestFunctions(t, root)
	out := map[string][]string{}
	for _, f := range features {
		var mine []string
		for name, file := range funcs {
			for _, mapped := range files[featureVar(f)] {
				if filepath.Clean(mapped) == filepath.Clean(file) {
					mine = append(mine, name)
					break
				}
			}
		}
		slices.Sort(mine)
		out[f] = mine
	}
	return out
}

// featureLegPartitionProblems checks that the legs of each split feature
// partition its tests. features is every feature; tests each feature's tests;
// legs each split feature's legs; lists the tests each named leg lists; runs
// the tests each leg's go test -run selects.
// featureCount is how many times s holds v.
func featureCount(s []string, v string) int {
	n := 0
	for _, e := range s {
		if e == v {
			n++
		}
	}
	return n
}

func featureLegPartitionProblems(features []string, tests, legs, lists, runs map[string][]string) []string {
	var problems []string
	for _, f := range slices.Sorted(maps.Keys(legs)) {
		toks := legs[f]
		if !slices.Contains(features, f) {
			problems = append(problems, "the Makefile splits "+f+", which `make -s print-integration-features` does not print"+
				"; fix: delete its IT_LEGS_ and IT_LEG_ lines")
			continue
		}
		rest := f + featureLegSep + featureRestLeg
		if slices.Index(toks, rest) != len(toks)-1 || featureCount(toks, rest) != 1 {
			problems = append(problems, f+" is split into the legs "+strings.Join(toks, " ")+
				" without its rest leg, once and last; fix: the Makefile adds "+rest+
				" to every split feature: it runs every test of "+f+" no other leg lists, so no test falls through")
		}
		all := tests[f]
		owner := map[string]string{}
		for _, tok := range toks {
			if featureLegBase(tok) != f {
				problems = append(problems, "the leg "+tok+" is listed among the legs of "+f)
				continue
			}
			if p := featureLegProject(tok); slices.Contains(features, p) {
				problems = append(problems, "the leg "+tok+" runs under the project suffix "+p+
					", which is also the feature "+p+"'s; fix: rename the leg")
			}
			if tok != rest {
				if len(lists[tok]) == 0 {
					problems = append(problems, "the leg "+tok+" lists no test; fix: list its tests in IT_LEG_ or delete it from IT_LEGS_")
				}
				for _, n := range lists[tok] {
					if !slices.Contains(all, n) {
						problems = append(problems, "the leg "+tok+" lists "+n+", which is not a test of "+f+
							"; fix: rename it to the test's name, or delete it from the leg's IT_LEG_ list")
					}
				}
			}
			if len(runs[tok]) == 0 {
				problems = append(problems, "the leg "+tok+" runs no test; fix: give it tests, or fold its tests into another leg")
			}
			for _, n := range runs[tok] {
				if !slices.Contains(all, n) {
					problems = append(problems, "the leg "+tok+" runs "+n+", which is not a test of "+f)
					continue
				}
				if prev, dup := owner[n]; dup {
					problems = append(problems, n+" runs in two legs of "+f+", "+prev+" and "+tok+
						"; fix: list it in one IT_LEG_ list only")
					continue
				}
				owner[n] = tok
			}
		}
		for _, n := range all {
			if _, ok := owner[n]; !ok {
				problems = append(problems, f+"'s test "+n+" runs in no leg of "+f+
					"; fix: the rest leg must run every test no named leg lists")
			}
		}
	}
	return problems
}

// TestIntegrationFeatureLegs_PartitionTheirFeature runs the partition check
// on the Makefile's legs, as go test selects them, and logs each leg's
// share: go test -v -run this test prints the counts.
func TestIntegrationFeatureLegs_PartitionTheirFeature(t *testing.T) {
	root := repoRoot(t)
	features := makefileFeatures(t, root)
	legs, lists := makefileLegs(t, root)
	tests := featureTests(t, root, features)
	runs := map[string][]string{}
	for _, f := range slices.Sorted(maps.Keys(legs)) {
		total := 0
		for _, tok := range legs[f] {
			runs[tok] = featureLegRun(t, root, tok)
			total += len(runs[tok])
			t.Logf("%s runs %d of %s's %d tests", tok, len(runs[tok]), f, len(tests[f]))
		}
		t.Logf("%s: %d legs run %d tests together, of %d", f, len(legs[f]), total, len(tests[f]))
		if len(tests[f]) == 0 {
			t.Errorf("found no tests of the split feature %s: a partition of nothing proves nothing", f)
		}
	}
	for _, p := range featureLegPartitionProblems(features, tests, legs, lists, runs) {
		t.Error(p)
	}
	// The rest leg Makefile prints is the leg it runs.
	for _, f := range slices.Sorted(maps.Keys(legs)) {
		rest := f + featureLegSep + featureRestLeg
		got, want := slices.Sorted(slices.Values(runs[rest])), slices.Sorted(slices.Values(lists[rest]))
		if !slices.Equal(got, want) {
			t.Errorf("print-integration-legs prints %s as %v; its go test -run selects %v", rest, want, got)
		}
	}
}

// featureLegFixture is a valid split: a has the legs a:x and a:rest.
func featureLegFixture() (features []string, tests, legs, lists, runs map[string][]string) {
	return []string{"a", "b"},
		map[string][]string{"a": {"T1", "T2", "T3"}, "b": {"T4"}},
		map[string][]string{"a": {"a:x", "a:rest"}},
		map[string][]string{"a:x": {"T1"}, "a:rest": {"T2", "T3"}},
		map[string][]string{"a:x": {"T1"}, "a:rest": {"T2", "T3"}}
}

func TestIntegrationFeatureLegs_PartitionProblemsCanFail(t *testing.T) {
	features, tests, legs, lists, runs := featureLegFixture()
	if p := featureLegPartitionProblems(features, tests, legs, lists, runs); len(p) != 0 {
		t.Fatalf("the valid fixture must have no problems, got %v", p)
	}
	cases := []struct {
		name  string
		edit  func(features *[]string, tests, legs, lists, runs map[string][]string)
		wants string
	}{
		{"no rest leg", func(_ *[]string, _, legs, _, runs map[string][]string) {
			legs["a"] = []string{"a:x"}
			delete(runs, "a:rest")
		}, "without its rest leg"},
		{"rest leg not last", func(_ *[]string, _, legs, _, _ map[string][]string) {
			legs["a"] = []string{"a:rest", "a:x"}
		}, "without its rest leg, once and last"},
		{"rest leg twice", func(_ *[]string, _, legs, _, _ map[string][]string) {
			legs["a"] = []string{"a:x", "a:rest", "a:rest"}
		}, "without its rest leg, once and last"},
		{"a test in two legs", func(_ *[]string, _, _, _, runs map[string][]string) {
			runs["a:rest"] = []string{"T1", "T2", "T3"}
		}, "T1 runs in two legs of a, a:x and a:rest"},
		{"a test in no leg", func(_ *[]string, _, _, _, runs map[string][]string) {
			runs["a:rest"] = []string{"T2"}
		}, "a's test T3 runs in no leg of a"},
		{"a new test in no leg", func(_ *[]string, tests, _, _, _ map[string][]string) {
			tests["a"] = append(tests["a"], "T9")
		}, "a's test T9 runs in no leg of a"},
		{"a stale name", func(_ *[]string, _, _, lists, _ map[string][]string) {
			lists["a:x"] = []string{"T1", "TOld"}
		}, "the leg a:x lists TOld, which is not a test of a"},
		{"another feature's test", func(_ *[]string, _, _, _, runs map[string][]string) {
			runs["a:x"] = []string{"T1", "T4"}
		}, "the leg a:x runs T4, which is not a test of a"},
		{"an empty named leg", func(_ *[]string, _, _, lists, runs map[string][]string) {
			lists["a:x"] = nil
			runs["a:x"] = nil
			runs["a:rest"] = []string{"T1", "T2", "T3"}
		}, "the leg a:x lists no test"},
		{"an empty rest leg", func(_ *[]string, _, _, lists, runs map[string][]string) {
			lists["a:x"] = []string{"T1", "T2", "T3"}
			runs["a:x"] = []string{"T1", "T2", "T3"}
			runs["a:rest"] = nil
		}, "the leg a:rest runs no test"},
		{"a leg named for a feature's project", func(features *[]string, _, _, _, _ map[string][]string) {
			*features = append(*features, "a-x")
		}, "which is also the feature a-x's"},
		{"an unknown feature split", func(_ *[]string, _, legs, _, _ map[string][]string) {
			legs["c"] = []string{"c:rest"}
		}, "the Makefile splits c"},
		{"another feature's leg", func(_ *[]string, _, legs, _, _ map[string][]string) {
			legs["a"] = []string{"a:x", "b:y", "a:rest"}
		}, "the leg b:y is listed among the legs of a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			features, tests, legs, lists, runs := featureLegFixture()
			tc.edit(&features, tests, legs, lists, runs)
			got := strings.Join(featureLegPartitionProblems(features, tests, legs, lists, runs), "\n")
			if !strings.Contains(got, tc.wants) {
				t.Fatalf("problems %q do not contain %q", got, tc.wants)
			}
		})
	}
}

// featureLegJobFixture is featureJobFixture with clustering split into the
// legs clustering:upgrade and clustering:rest, and sql into sql:slow and
// sql:rest, each in one entry.
func featureLegJobFixture(t *testing.T) (string, map[string][]string) {
	t.Helper()
	body := featureJobFixture
	for _, r := range [][2]string{
		{"          - group: clustering\n            features: clustering\n",
			"          - group: clustering-upgrade\n            features: clustering:upgrade\n" +
				"          - group: clustering-rest\n            features: clustering:rest\n"},
		{"features: audit sql\n", "features: audit sql:slow sql:rest\n"},
	} {
		next := strings.Replace(body, r[0], r[1], 1)
		if next == body {
			t.Fatalf("the leg fixture's edit %q did not apply", r[0])
		}
		body = next
	}
	return body, map[string][]string{
		"clustering": {"clustering:upgrade", "clustering:rest"},
		"sql":        {"sql:slow", "sql:rest"},
	}
}

// TestIntegrationFeatureLegs_JobProblems: a split feature's legs, each in
// one entry, are a valid layout; one leg missing (the rest leg above all),
// listed twice, unknown, misnamed, or the feature listed whole, is not.
func TestIntegrationFeatureLegs_JobProblems(t *testing.T) {
	body, legs := featureLegJobFixture(t)
	if p := featureJobProblems([]byte(body), featureFixtureWant, legs); len(p) != 0 {
		t.Fatalf("the valid leg fixture must have no problems, got %v", p)
	}
	if p := featureJobProblems([]byte(featureJobFixture), featureFixtureWant, legs); len(p) == 0 {
		t.Fatal("the unsplit fixture must fail against split legs: the gate does not read the legs")
	}
	cases := []struct {
		name, old, new string
		want           string
	}{
		{"the rest leg missing", "          - group: clustering-rest\n            features: clustering:rest\n", "",
			"runs no job for the leg clustering:rest of the split feature clustering"},
		{"a packed rest leg missing", "features: audit sql:slow sql:rest\n", "features: audit sql:slow\n",
			"runs no job for the leg sql:rest of the split feature sql"},
		{"a named leg missing", "features: audit sql:slow sql:rest\n", "features: audit sql:rest\n",
			"runs no job for the leg sql:slow"},
		{"the feature listed whole", "features: audit sql:slow sql:rest\n", "features: audit sql\n",
			"runs sql whole, which the Makefile splits into the legs sql:slow sql:rest"},
		{"a cluster feature listed whole", "          - group: clustering-upgrade\n            features: clustering:upgrade\n          - group: clustering-rest\n            features: clustering:rest\n",
			"          - group: clustering\n            features: clustering\n",
			"integration-cluster runs clustering whole"},
		{"a leg twice", "features: audit sql:slow sql:rest\n", "features: audit sql:slow sql:rest sql:slow\n",
			"lists sql:slow twice"},
		{"a leg in two entries", "          - group: key-value\n            features: key-value\n",
			"          - group: key-value\n            features: key-value\n          - group: sql-rest\n            features: sql:rest\n",
			"runs sql:rest in two jobs"},
		{"an unknown leg", "features: audit sql:slow sql:rest\n", "features: audit sql:slow sql:rest sql:fast\n",
			`lists "sql:fast", which ` + "`make -s print-integration-legs`" + ` does not print`},
		{"a one-leg entry misnamed", "- group: clustering-rest\n", "- group: clustering-r\n",
			"entry clustering-r runs only clustering:rest; fix: name the entry clustering-rest"},
		{"a packed entry named for a leg", "- group: features-1\n", "- group: sql-slow\n",
			"entry sql-slow runs audit sql:slow sql:rest"},
		{"a cluster leg in the feature jobs", "          - group: clustering-upgrade\n            features: clustering:upgrade\n", "",
			"integration-cluster does not run clustering:upgrade, a leg of the cluster feature clustering"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mutated := strings.Replace(body, tc.old, tc.new, 1)
			if mutated == body {
				t.Fatal("the mutation did not apply: the case tests the valid fixture")
			}
			if tc.name == "a cluster leg in the feature jobs" {
				mutated = strings.Replace(mutated, "features: audit sql:slow sql:rest\n", "features: audit sql:slow sql:rest clustering:upgrade\n", 1)
			}
			got := strings.Join(featureJobProblems([]byte(mutated), featureFixtureWant, legs), "\n")
			if !strings.Contains(got, tc.want) {
				t.Fatalf("problems %q do not contain %q", got, tc.want)
			}
		})
	}
}

// TestIntegrationFeatureLegs_MakeRunsALegUnderItsOwnProject: a leg in
// IT_FEATURES runs its own -run selection under <IT_PROJECT>-<feature>-<leg>,
// and docker-down-it downs that project.
func TestIntegrationFeatureLegs_MakeRunsALegUnderItsOwnProject(t *testing.T) {
	root := repoRoot(t)
	legs, _ := makefileLegs(t, root)
	if len(legs) == 0 {
		t.Fatal("make -s print-integration-legs printed no leg: this test has nothing to run")
	}
	f := slices.Sorted(maps.Keys(legs))[0]
	tok := legs[f][0]
	proj := "qrdb-ci-x-" + featureLegProject(tok)
	run := featureLegRun(t, root, tok)
	out := makeOutput(t, root, "-n", "integration-test-features", "IT_FEATURES="+tok+" audit",
		"IT_FEATURES_IN=image", "IT_PROJECT=qrdb-ci-x", "IT_PREBUILT=1", "IT_IMAGE=sha256:abc")
	at := 0
	for _, want := range []string{
		"-p '" + proj + "' \\\n\trun --rm integration",
		"-run '^(" + strings.Join(run, "|") + ")$'",
		"-p '" + proj + "' down --volumes --remove-orphans",
		"-p 'qrdb-ci-x-audit' \\\n\trun --rm integration",
		"integration-test-features: all 2 passed",
	} {
		i := strings.Index(out[at:], want)
		if i < 0 {
			t.Fatalf("make -n integration-test-features IT_FEATURES='%s audit' = %q; want %q in it after the steps before it", tok, out, want)
		}
		at += i + len(want)
	}
	down := makeOutput(t, root, "-n", "docker-down-it", "IT_PROJECT=qrdb-ci-x", "IT_FEATURES="+tok+" audit")
	if want := "for f in " + featureLegProject(tok) + " audit; do"; !strings.Contains(down, want) {
		t.Fatalf("make -n docker-down-it IT_FEATURES='%s audit' = %q; want %q in it", tok, down, want)
	}
}

// TestIntegrationFeatureLegs_UnknownLegRefused: a leg the feature does not
// have stops both targets before go test, never running the whole feature.
func TestIntegrationFeatureLegs_UnknownLegRefused(t *testing.T) {
	root := repoRoot(t)
	legs, _ := makefileLegs(t, root)
	if len(legs) == 0 {
		t.Fatal("make -s print-integration-legs printed no leg: this test has nothing to run")
	}
	f := slices.Sorted(maps.Keys(legs))[0]
	for _, args := range [][]string{
		{"-n", "integration-test-feature", "FEATURE=" + f, "IT_LEG=no-such-leg"},
		{"-n", "integration-test", "IT_FEATURE=" + f, "IT_LEG=no-such-leg", "IT_PREBUILT=1", "IT_IMAGE=sha256:abc"},
	} {
		out := makeOutput(t, root, args...)
		refusal := f + " has no leg no-such-leg (make -s print-integration-legs)\"; exit 2;"
		i := strings.Index(out, refusal)
		if i < 0 {
			t.Fatalf("make %s = %q; want the refusal %q", strings.Join(args, " "), out, refusal)
		}
		if j := strings.Index(out, "go test"); j >= 0 && j < i {
			t.Fatalf("make %s = %q; want the refusal before any go test", strings.Join(args, " "), out)
		}
	}
}
