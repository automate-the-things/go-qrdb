// Gate test for the hosted Go cache classes (#2182, owner ruling 1906).
//
// The repository's Actions cache holds 10 GB; past it GitHub evicts the
// least recently used entry. One entry per job and per coverage leg grew
// past it (10.48 GB on 2026-12-10, five coverage legs evicted and cold),
// so ci.yml keeps three classes of `$RUNNER_TEMP/ci-cache` entry, each
// saved by one job:
//
//   - every actions/cache restore or save of that path uses one of the
//     classes in cacheClassSaver, keyed
//     go-<class>-${{ hashFiles('**/go.sum') }}-${{ github.sha }}, and a
//     restore falls back to that class's two prefixes alone;
//   - each class is saved by exactly the job cacheClassSaver names, in one
//     step (a matrix job narrows its save to one leg that its matrix
//     lists), under env.CI_CACHE_SAVE == 'true' and a hosted runner,
//     nothing ORed, so a pull request or merge-queue run only restores
//     what main's nightly wrote;
//   - the step before each save trims the directory to that job's working
//     set with scripts/ci-cache-trim.sh under the save's own if:;
//   - every restored class has its saver.
//
// A new class is added here first, with its expected size, so the set is
// sized against the 10 GB before it lands.
package buildgates

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const (
	// cacheClassPath is the hosted Go cache directory
	// (scripts/ci-cache-dir.sh: CI_CACHE_DIR=$RUNNER_TEMP/ci-cache).
	cacheClassPath = "${{ runner.temp }}/ci-cache"
	// cacheClassKeyTail follows go-<class>- in every key.
	cacheClassKeyTail = "${{ hashFiles('**/go.sum') }}-${{ github.sha }}"
	// cacheClassTrim is the run of the trim step before each save, then
	// the class.
	cacheClassTrim = `bash scripts/ci-cache-trim.sh "$RUNNER_TEMP/ci-cache" `
)

// cacheClassSaver is each class and the one ci.yml job that saves it.
// Sizes measured 2026-12-10 02:30Z before the trim: go-lint 6.36 GB (lint
// and its tag-set sweeps, with up to five nights of unused objects),
// go-build 1.55 GB (as go-test-tags), go-coverage 0.1-0.66 GB per leg.
var cacheClassSaver = map[string]string{
	"lint":     "lint",
	"build":    "test-tags",
	"coverage": "coverage",
}

// cacheClassLeg is the one matrix leg that saves a matrix job's class.
var cacheClassLeg = map[string]string{
	"coverage": "rest",
}

var cacheClassKeyRe = regexp.MustCompile(`^go-([a-z0-9-]+)-` + regexp.QuoteMeta(cacheClassKeyTail) + `$`)

// cacheClassProblems checks a ci.yml body against the rules above.
func cacheClassProblems(body []byte) []string {
	wf, err := parseRunnerWorkflow(body)
	if err != nil {
		return []string{ciFile + ": not parseable YAML: " + err.Error()}
	}
	var problems []string
	add := func(format string, a ...any) {
		problems = append(problems, ciFile+": "+fmt.Sprintf(format, a...))
	}
	saved := map[string][]string{}
	restored := map[string][]string{}
	for _, name := range slices.Sorted(func(yield func(string) bool) {
		for n := range wf.Jobs {
			if !yield(n) {
				return
			}
		}
	}) {
		job := wf.Jobs[name]
		for i, s := range job.Steps {
			save := strings.HasPrefix(s.Uses, cacheSaveAction)
			if !save && !strings.HasPrefix(s.Uses, cacheRestoreAction) || s.With["path"] != cacheClassPath {
				continue
			}
			m := cacheClassKeyRe.FindStringSubmatch(s.With["key"])
			if m == nil {
				add("job %s step %q keys %q, not go-<class>-%s", name, s.Name, s.With["key"], cacheClassKeyTail)
				continue
			}
			class := m[1]
			saver, known := cacheClassSaver[class]
			if !known {
				add("job %s step %q uses cache class %q, not one of %v; a new class is sized against the 10 GB limit here first (#2182)", name, s.Name, class, slices.Sorted(func(yield func(string) bool) {
					for c := range cacheClassSaver {
						if !yield(c) {
							return
						}
					}
				}))
				continue
			}
			if !save {
				restored[class] = append(restored[class], name)
				want := "go-" + class + "-${{ hashFiles('**/go.sum') }}-\ngo-" + class + "-"
				if got := strings.TrimSpace(s.With["restore-keys"]); got != want {
					add("job %s restores class %s with restore-keys %q, want %q", name, class, got, want)
				}
				continue
			}
			saved[class] = append(saved[class], name)
			if name != saver {
				add("job %s saves class %s, which only %s saves (#2182)", name, class, saver)
			}
			if !strings.Contains(s.If, cachePublishTerm) || !strings.Contains(s.If, hostedStepTerm) || strings.Contains(s.If, "||") {
				add("job %s saves class %s under if: %q; only the nightly schedule on main saves, on a hosted runner (%s && %s, nothing ORed)", name, class, s.If, cachePublishTerm, hostedStepTerm)
			}
			legs := matrixValues(job.Strategy.Matrix, "leg")
			if len(legs) > 0 {
				leg := cacheClassLeg[class]
				if leg == "" || !strings.Contains(s.If, "matrix.leg == '"+leg+"'") || !slices.Contains(legs, leg) {
					add("job %s saves class %s from every matrix leg (if: %q); one leg, cacheClassLeg %q, must save it and be in the matrix %v", name, class, s.If, leg, legs)
				}
			}
			if i == 0 || job.Steps[i-1].Run != cacheClassTrim+"go-"+class || job.Steps[i-1].If != s.If {
				add("job %s saves class %s without the step before it running %q under the save's if:", name, class, cacheClassTrim+"go-"+class)
			}
		}
	}
	for _, class := range slices.Sorted(func(yield func(string) bool) {
		for c := range cacheClassSaver {
			if !yield(c) {
				return
			}
		}
	}) {
		if len(saved[class]) > 1 {
			add("class %s is saved by %d steps (%v); one saver per class", class, len(saved[class]), saved[class])
		}
		if len(restored[class]) > 0 && len(saved[class]) == 0 {
			add("class %s is restored by %v and saved by no job", class, restored[class])
		}
	}
	return problems
}

func readCIFile(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", ciFile))
	if err != nil {
		t.Fatalf("read %s: %v", ciFile, err)
	}
	return b
}

func TestCICacheClasses(t *testing.T) {
	body := readCIFile(t)
	for _, p := range cacheClassProblems(body) {
		t.Error(p)
	}
	// Discovery floor: each class saved once and restored somewhere.
	n := strings.Count(string(body), "uses: "+cacheSaveAction)
	if n < len(cacheClassSaver) {
		t.Errorf("%s has %d cache saves, under the %d classes", ciFile, n, len(cacheClassSaver))
	}
}

func TestCICacheClasses_CanFail(t *testing.T) {
	body := string(readCIFile(t))
	lintSave := "          key: go-lint-" + cacheClassKeyTail + "\n\n"
	coverIf := " && matrix.leg == 'rest' }}"
	cases := map[string]struct{ old, new, want string }{
		"a class per coverage leg": {
			"key: go-coverage-" + cacheClassKeyTail, "key: go-coverage-${{ matrix.leg }}-" + cacheClassKeyTail, "not go-<class>-",
		},
		"an unlisted class": {
			"key: go-build-" + cacheClassKeyTail, "key: go-image-" + cacheClassKeyTail, `cache class "image"`,
		},
		"a save off CI_CACHE_SAVE": {
			"        if: ${{ !cancelled() && env.CI_CACHE_SAVE == 'true' && runner.environment == 'github-hosted' }}\n        uses: actions/cache/save@",
			"        if: ${{ !cancelled() && runner.environment == 'github-hosted' }}\n        uses: actions/cache/save@",
			"only the nightly schedule on main saves",
		},
		"a second saver": {
			lintSave,
			lintSave + "      - name: Save again\n        if: ${{ !cancelled() && env.CI_CACHE_SAVE == 'true' && runner.environment == 'github-hosted' }}\n        uses: actions/cache/save@0000000000000000000000000000000000000000 # v6\n        with:\n          path: ${{ runner.temp }}/ci-cache\n          key: go-lint-" + cacheClassKeyTail + "\n\n",
			"one saver per class",
		},
		"a save from every coverage leg": {coverIf, " }}", "from every matrix leg"},
		"a save without its trim": {
			`run: bash scripts/ci-cache-trim.sh "$RUNNER_TEMP/ci-cache" go-build`, "run: true", "without the step before it",
		},
		"a restore of another class's entries": {
			"            go-lint-${{ hashFiles('**/go.sum') }}-\n            go-lint-\n",
			"            go-lint-${{ hashFiles('**/go.sum') }}-\n            go-\n",
			"restore-keys",
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(body, c.old) {
				t.Fatalf("fixture anchor %q not in %s", c.old, ciFile)
			}
			problems := cacheClassProblems([]byte(strings.ReplaceAll(body, c.old, c.new)))
			if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, c.want) }) {
				t.Errorf("mutation %q: no problem naming %q; got %q", name, c.want, problems)
			}
		})
	}
}
