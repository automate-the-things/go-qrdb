// test_tags_legs_test.go is the gate over CI's test-tags legs (#2248).
//
// ci.yml's `test-tags` job runs `make test-tags` as parallel matrix legs, one
// per name in the Makefile's TEST_TAGS_LEGS, each `make test-tags-leg
// TEST_TAGS_LEG=<leg>`: one TEST_TAGS_SETS combination through
// scripts/test-tags.sh, or the codec_cbor run. In series the job was the
// longest on the merge_group critical path (CI Budget, #2248). The legs are
// the evidence `make test-tags` passes only while they together are exactly
// its runs (sharded, not narrowed: ruling 1906), so this gate fails when:
//
//   - a run of `make -n test-tags` is in no leg, a leg runs nothing or a run
//     outside `make test-tags`, or a run is in two legs;
//   - ci.yml's matrix is not TEST_TAGS_LEGS, or lets one leg's failure cancel
//     the others;
//   - the job does not run the matrix's leg in exactly one step, or still runs
//     the whole of `make test-tags`;
//   - make test-objstore-cloud, which no other job runs, does not run on
//     exactly one leg.
//
// Discovery floors on the leg and run counts keep an empty parse from passing.
package buildgates

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

const (
	testTagsJob       = "test-tags"
	testTagsJobName   = "Unit [make test-tags-leg ${{ matrix.leg }}]"
	testTagsFastName  = "|Unit [make test-tags-leg |"
	testTagsLegTarget = "make -k test-tags-leg TEST_TAGS_LEG='$TEST_TAGS_LEG'"
	testTagsLegEnv    = "${{ matrix.leg }}"
	testTagsObjstore  = "make -k test-objstore-cloud"

	// Floors, under today's counts (6 legs; 5 combinations and the codec_cbor
	// run), so a broken listing fails rather than checks nothing.
	testTagsLegFloor = 6
	testTagsRunFloor = 6
)

// testTagsWhole matches a step that still runs all of `make test-tags`.
var testTagsWhole = regexp.MustCompile(`make (-k )?test-tags([ '"]|$)`)

// testTagsScript matches a scripts/test-tags.sh call in `make -n` output.
var testTagsScript = regexp.MustCompile(`scripts/test-tags\.sh "([^"]*)" "([^"]*)"`)

// testTagsOneLeg matches an if: that holds a step to one matrix leg.
var testTagsOneLeg = regexp.MustCompile(`&& matrix\.leg == '([^']+)'`)

// testTagsWorkflow is the slice of ci.yml the gate reads.
type testTagsWorkflow struct {
	Jobs map[string]struct {
		Name     string `yaml:"name"`
		Strategy struct {
			FailFast *bool          `yaml:"fail-fast"`
			Matrix   map[string]any `yaml:"matrix"`
		} `yaml:"strategy"`
		Steps []struct {
			Name string            `yaml:"name"`
			If   string            `yaml:"if"`
			Env  map[string]string `yaml:"env"`
			Run  string            `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// testTagsRuns turns `make -s -n` output into its test runs, one per tag
// combination of a scripts/test-tags.sh call and one per plain go test line,
// so the legs' runs and test-tags' compare one to one.
func testTagsRuns(dryRun string) []string {
	var runs []string
	for line := range strings.Lines(dryRun) {
		line = strings.TrimSpace(line)
		if m := testTagsScript.FindStringSubmatch(line); m != nil {
			for _, set := range strings.Fields(m[1]) {
				runs = append(runs, "go test -tags "+set+" "+m[2])
			}
			continue
		}
		if strings.Contains(line, " test -count=1 -tags=") {
			runs = append(runs, line)
		}
	}
	return runs
}

// testTagsPartitionProblems checks every leg runs something, each run of
// all is in exactly one leg, and no leg runs what all does not.
func testTagsPartitionProblems(legs []string, legRuns map[string][]string, all []string) []string {
	var problems []string
	legOf := map[string]string{}
	for _, l := range legs {
		if len(legRuns[l]) == 0 {
			problems = append(problems, "test-tags leg "+strconv.Quote(l)+" runs nothing; fix: delete it "+
				"from TEST_TAGS_LEGS, or give it its TEST_TAGS_SET_"+l)
		}
		for _, r := range legRuns[l] {
			if prev, dup := legOf[r]; dup {
				problems = append(problems, "test-tags leg "+l+" runs "+strconv.Quote(r)+", which leg "+prev+
					" runs too; fix: each combination in one TEST_TAGS_SET_<leg>")
				continue
			}
			legOf[r] = l
			if !slices.Contains(all, r) {
				problems = append(problems, "test-tags leg "+l+" runs "+strconv.Quote(r)+
					", which `make test-tags` does not; fix: correct test-tags-leg")
			}
		}
	}
	for _, r := range all {
		if _, ok := legOf[r]; !ok {
			problems = append(problems, "`make test-tags` runs "+strconv.Quote(r)+", which no test-tags leg "+
				"runs; fix: add it to a TEST_TAGS_LEGS leg (shard, never narrow)")
		}
	}
	return problems
}

// testTagsJobProblems checks ci.yml's test-tags job against the Makefile's legs.
func testTagsJobProblems(body []byte, legs []string) []string {
	var wf testTagsWorkflow
	if err := gocodecyaml.New[testTagsWorkflow]().Unmarshal(body, &wf); err != nil {
		return []string{"parse ci.yml: " + err.Error()}
	}
	job, ok := wf.Jobs[testTagsJob]
	if !ok {
		return []string{"ci.yml has no " + testTagsJob + " job"}
	}
	var problems []string
	if job.Name != testTagsJobName {
		problems = append(problems, testTagsJob+"'s name is "+strconv.Quote(job.Name)+"; want "+
			strconv.Quote(testTagsJobName)+", one name per leg")
	}
	if job.Strategy.FailFast == nil || *job.Strategy.FailFast {
		problems = append(problems, testTagsJob+" lacks `fail-fast: false`: one failing leg would cancel the "+
			"others, and their combinations would go untested")
	}
	problems = append(problems, testTagsMatrixProblems(job.Strategy.Matrix, legs)...)
	runs, objstore := 0, 0
	for _, s := range job.Steps {
		if testTagsWhole.MatchString(s.Run) {
			problems = append(problems, testTagsJob+"'s step "+strconv.Quote(s.Name)+" runs all of `make "+
				"test-tags` on every leg; want "+testTagsLegTarget)
		}
		if strings.Contains(s.Run, testTagsObjstore) {
			objstore++
			if m := testTagsOneLeg.FindStringSubmatch(s.If); m == nil || !slices.Contains(legs, m[1]) {
				problems = append(problems, testTagsJob+"'s step "+strconv.Quote(s.Name)+" runs on every leg "+
					"or on none; want its if: to name one leg, `matrix.leg == '<leg>'`")
			}
		}
		if !strings.Contains(s.Run, "test-tags-leg") {
			continue
		}
		runs++
		if s.Env["TEST_TAGS_LEG"] != testTagsLegEnv || !strings.Contains(s.Run, testTagsLegTarget) {
			problems = append(problems, testTagsJob+"'s step "+strconv.Quote(s.Name)+" does not run the matrix's "+
				"leg; want env TEST_TAGS_LEG: "+testTagsLegEnv+" and "+testTagsLegTarget)
		}
	}
	if runs != 1 {
		problems = append(problems, testTagsJob+" has "+strconv.Itoa(runs)+" steps running test-tags-leg; want exactly one")
	}
	if objstore != 1 {
		problems = append(problems, testTagsJob+" has "+strconv.Itoa(objstore)+" steps running "+
			strconv.Quote(testTagsObjstore)+"; want exactly one, on one leg")
	}
	return problems
}

// testTagsMatrixProblems checks the matrix is one literal `leg:` list naming
// every Makefile leg once.
func testTagsMatrixProblems(m map[string]any, legs []string) []string {
	if _, ok := m["leg"]; !ok || len(m) != 1 {
		return []string{testTagsJob + "'s matrix is not one `leg:` list: any other axis multiplies or edits the legs"}
	}
	list, ok := m["leg"].([]any)
	if !ok {
		return []string{testTagsJob + "'s matrix leg is not a literal list"}
	}
	var problems []string
	var got []string
	for _, e := range list {
		leg, ok := e.(string)
		if !ok {
			problems = append(problems, testTagsJob+"'s matrix leg list has an entry that is not a name")
			continue
		}
		if slices.Contains(got, leg) {
			problems = append(problems, testTagsJob+"'s matrix names leg "+strconv.Quote(leg)+" twice")
			continue
		}
		got = append(got, leg)
		if !slices.Contains(legs, leg) {
			problems = append(problems, testTagsJob+"'s matrix names leg "+strconv.Quote(leg)+
				", which `make -s print-test-tags-legs` does not print; fix: delete it from the matrix")
		}
	}
	for _, l := range legs {
		if !slices.Contains(got, l) {
			problems = append(problems, testTagsJob+"'s matrix runs no leg "+strconv.Quote(l)+
				", which `make -s print-test-tags-legs` prints; fix: add it to the matrix")
		}
	}
	return problems
}

func TestTestTagsLegs_LegsPartitionTestTags(t *testing.T) {
	root := repoRoot(t)
	legs := strings.Fields(makeOutput(t, root, "print-test-tags-legs"))
	if len(legs) < testTagsLegFloor {
		t.Fatalf("`make -s print-test-tags-legs` printed %d legs, below the floor of %d", len(legs), testTagsLegFloor)
	}
	all := testTagsRuns(makeOutput(t, root, "-n", "test-tags"))
	if len(all) < testTagsRunFloor {
		t.Fatalf("`make -n test-tags` runs %d tests, below the floor of %d", len(all), testTagsRunFloor)
	}
	legRuns := make(map[string][]string, len(legs))
	for _, l := range legs {
		legRuns[l] = testTagsRuns(makeOutput(t, root, "-n", "test-tags-leg", "TEST_TAGS_LEG="+l))
	}
	for _, p := range testTagsPartitionProblems(legs, legRuns, all) {
		t.Error(p)
	}

	body, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatalf("read ci.yml: %v", err)
	}
	for _, p := range testTagsJobProblems(body, legs) {
		t.Error(p)
	}
	// The PR-proof guard's FAST list matches jobs by name prefix: the legs
	// must keep matching it, or no PR run proves a merge_group tree.
	if !strings.Contains(string(body), testTagsFastName) {
		t.Errorf("ci.yml's FAST list lacks %q; the PR-proof guard would match no test-tags leg", testTagsFastName)
	}
}

func TestTestTagsLegs_Runs(t *testing.T) {
	dry := "case \" a \" in *\" a \"*) ;; esac\n" +
		"GOTEST=\"go test\" ./scripts/test-tags.sh \"x,y x\" \"./cmd/... ./pkg/s\"\n" +
		"go test -count=1 -tags=x,cbor ./pkg/dao\n"
	want := []string{"go test -tags x,y ./cmd/... ./pkg/s", "go test -tags x ./cmd/... ./pkg/s",
		"go test -count=1 -tags=x,cbor ./pkg/dao"}
	if got := testTagsRuns(dry); !slices.Equal(got, want) {
		t.Fatalf("testTagsRuns = %q, want %q", got, want)
	}
}

func TestTestTagsLegs_PartitionProblems(t *testing.T) {
	legs := []string{"a", "b"}
	all := []string{"r1", "r2", "r3"}
	cases := []struct {
		name    string
		legRuns map[string][]string
		want    string
	}{
		{"valid", map[string][]string{"a": {"r1", "r3"}, "b": {"r2"}}, ""},
		{"missing", map[string][]string{"a": {"r1"}, "b": {"r2"}}, `runs "r3", which no test-tags leg`},
		{"duplicate", map[string][]string{"a": {"r1", "r2"}, "b": {"r2", "r3"}}, `leg b runs "r2", which leg a runs too`},
		{"empty leg", map[string][]string{"a": nil, "b": {"r1", "r2", "r3"}}, `leg "a" runs nothing`},
		{"outside test-tags", map[string][]string{"a": {"r1", "x"}, "b": {"r2", "r3"}}, `leg a runs "x"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := testTagsPartitionProblems(legs, c.legRuns, all)
			if c.want == "" {
				if len(p) != 0 {
					t.Fatalf("want no problems, got %q", p)
				}
				return
			}
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, c.want) }) {
				t.Fatalf("want a problem containing %q, got %q", c.want, p)
			}
		})
	}
}

const testTagsJobFixture = `jobs:
  test-tags:
    name: Unit [make test-tags-leg ${{ matrix.leg }}]
    strategy:
      fail-fast: false
      matrix:
        leg:
          - a
          - cbor
    steps:
      - name: make test-tags-leg ${{ matrix.leg }}
        env:
          TEST_TAGS_LEG: ${{ matrix.leg }}
        run: scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "make -k test-tags-leg TEST_TAGS_LEG='$TEST_TAGS_LEG' GO_BUILD_TAGS='$GO_BUILD_TAGS'"
      - name: make test-objstore-cloud
        if: ${{ !cancelled() && matrix.leg == 'cbor' }}
        run: scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "make -k test-objstore-cloud GO_BUILD_TAGS='$GO_BUILD_TAGS'"
`

func TestTestTagsLegs_JobProblems(t *testing.T) {
	legs := []string{"a", "cbor"}
	if p := testTagsJobProblems([]byte(testTagsJobFixture), legs); len(p) != 0 {
		t.Fatalf("valid fixture: want no problems, got %q", p)
	}
	cases := []struct {
		name, old, new, want string
	}{
		{"leg missing", "          - cbor\n", "", `runs no leg "cbor"`},
		{"unknown leg", "- cbor\n", "- cbor\n          - b\n", `names leg "b"`},
		{"leg twice", "- cbor\n", "- a\n", `names leg "a" twice`},
		{"extra axis", "        leg:", "        os: [x]\n        leg:", "not one `leg:` list"},
		{"computed matrix", "leg:\n          - a\n          - cbor", "leg: ${{ fromJSON(needs.x.outputs.legs) }}", "is not a literal list"},
		{"fail-fast", "fail-fast: false", "fail-fast: true", "fail-fast: false"},
		{"one name", "name: Unit [make test-tags-leg ${{ matrix.leg }}]", "name: Unit [make test-tags]", "test-tags's name is"},
		{"fixed leg", "TEST_TAGS_LEG='$TEST_TAGS_LEG'", "TEST_TAGS_LEG=a", "does not run the matrix's leg"},
		{"no leg env", "          TEST_TAGS_LEG: ${{ matrix.leg }}\n", "", "does not run the matrix's leg"},
		{"serial again", "make -k test-tags-leg TEST_TAGS_LEG='$TEST_TAGS_LEG'", "make -k test-tags", "runs all of `make test-tags`"},
		{"objstore every leg", " && matrix.leg == 'cbor'", "", "runs on every leg or on none"},
		{"objstore unknown leg", "matrix.leg == 'cbor'", "matrix.leg == 'b'", "runs on every leg or on none"},
		{"objstore dropped", "make -k test-objstore-cloud", "make -k test-objstore", `0 steps running "make -k test-objstore-cloud"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			body := strings.Replace(testTagsJobFixture, c.old, c.new, 1)
			if body == testTagsJobFixture {
				t.Fatalf("mutation %q did not apply", c.old)
			}
			p := testTagsJobProblems([]byte(body), legs)
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, c.want) }) {
				t.Fatalf("want a problem containing %q, got %q", c.want, p)
			}
		})
	}
}
