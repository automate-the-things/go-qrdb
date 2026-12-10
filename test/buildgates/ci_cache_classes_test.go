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

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// The Go caches a workflow keeps in the Actions cache (#2182, ruling 1906:
// the whole set well under the 10 GB limit). Two classes, each one directory
// of the hosted cache root: go-build, the one Go build cache every Go job
// restores, and go-lint, golangci-lint's own cache. One job saves both, after
// trimming them to what that job used.
const (
	cacheSaveJob  = "lint"
	cacheTrimStep = "scripts/ci-cache-trim.sh"
	cacheDirStep  = "scripts/ci-cache-dir.sh"
	cacheClassGo  = "go-build"
)

var cacheClassPaths = map[string]string{
	cacheClassGo: "${{ runner.temp }}/ci-cache/gobuild",
	"go-lint":    "${{ runner.temp }}/ci-cache/golangci",
}

type cacheClassStep struct {
	Uses string            `yaml:"uses"`
	Run  string            `yaml:"run"`
	With map[string]string `yaml:"with"`
}

type cacheClassWorkflow struct {
	Jobs map[string]struct {
		Steps []cacheClassStep `yaml:"steps"`
	} `yaml:"jobs"`
}

// cacheClassOf is the class a cache key names: its text before the first
// "-${{", or the whole key.
func cacheClassOf(key string) string {
	if i := strings.Index(key, "-${{"); i >= 0 {
		return key[:i]
	}
	return key
}

// cacheClassProblems lists every way a workflow's Go caches leave the two
// classes: an unknown class, a class at another path, a restore key that
// reaches another class, a class saved by no step or by more than one, a save
// outside cacheSaveJob or before its trim, and a job that points its stages
// at the Go caches without restoring go-build.
func cacheClassProblems(body []byte) ([]string, error) {
	var wf cacheClassWorkflow
	if err := gocodecyaml.New[cacheClassWorkflow]().Unmarshal(body, &wf); err != nil {
		return nil, err
	}
	var problems []string
	add := func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) }
	saves := map[string][]string{}
	names := make([]string, 0, len(wf.Jobs))
	for name := range wf.Jobs {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		trimmed, pointed, restoresGo := false, false, false
		for _, s := range wf.Jobs[name].Steps {
			if strings.Contains(s.Run, cacheTrimStep) {
				trimmed = true
			}
			if strings.Contains(s.Run, cacheDirStep) {
				pointed = true
			}
			save := strings.HasPrefix(s.Uses, cacheSaveAction)
			restore := strings.HasPrefix(s.Uses, cacheRestoreAction)
			if strings.HasPrefix(s.Uses, cacheAction) {
				add("job %s uses the combined actions/cache", name)
				continue
			}
			if (!save && !restore) || strings.Contains(s.With["path"], "ci-image-digests") {
				continue
			}
			class := cacheClassOf(s.With["key"])
			want, known := cacheClassPaths[class]
			if !known {
				add("job %s keeps a cache of class %q, not go-build or go-lint (#2182)", name, class)
				continue
			}
			if s.With["path"] != want {
				add("job %s keeps class %s at %q, not %q", name, class, s.With["path"], want)
			}
			for _, rk := range strings.Split(s.With["restore-keys"], "\n") {
				if rk = strings.TrimSpace(rk); rk != "" && !strings.HasPrefix(rk, class+"-") {
					add("job %s restores class %s from key %q of another class", name, class, rk)
				}
			}
			if restore && class == cacheClassGo {
				restoresGo = true
			}
			if save {
				saves[class] = append(saves[class], name)
				if name != cacheSaveJob {
					add("job %s saves class %s; only job %s saves the Go caches", name, class, cacheSaveJob)
				}
				if !trimmed {
					add("job %s saves class %s before %s trims it", name, class, cacheTrimStep)
				}
			}
		}
		if pointed && !restoresGo {
			add("job %s points its stages at the Go caches without restoring %s", name, cacheClassGo)
		}
	}
	classes := make([]string, 0, len(cacheClassPaths))
	for class := range cacheClassPaths {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	for _, class := range classes {
		if n := len(saves[class]); n != 1 {
			add("class %s is saved by %d steps %v, not exactly one", class, n, saves[class])
		}
	}
	return problems, nil
}

// cacheClassFixture is a workflow whose Go caches keep the two classes.
const cacheClassFixture = `jobs:
  lint:
    steps:
      - name: Restore the Go build cache
        uses: actions/cache/restore@0000000000000000000000000000000000000000 # v6.1.0
        with:
          path: ${{ runner.temp }}/ci-cache/gobuild
          key: go-build-${{ hashFiles('**/go.sum') }}-${{ github.sha }}
          restore-keys: |
            go-build-${{ hashFiles('**/go.sum') }}-
            go-build-
      - name: Restore the golangci-lint cache
        uses: actions/cache/restore@0000000000000000000000000000000000000000 # v6.1.0
        with:
          path: ${{ runner.temp }}/ci-cache/golangci
          key: go-lint-${{ hashFiles('**/go.sum') }}-${{ github.sha }}
          restore-keys: |
            go-lint-${{ hashFiles('**/go.sum') }}-
            go-lint-
      - run: bash scripts/ci-cache-dir.sh >> "$GITHUB_ENV"
      - run: make lint
      - run: scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "sh scripts/ci-cache-trim.sh '$CI_CACHE_START' /cache/gobuild /cache/golangci"
      - name: Save the Go build cache (main)
        uses: actions/cache/save@0000000000000000000000000000000000000000 # v6.1.0
        with:
          path: ${{ runner.temp }}/ci-cache/gobuild
          key: go-build-${{ hashFiles('**/go.sum') }}-${{ github.sha }}
      - name: Save the golangci-lint cache (main)
        uses: actions/cache/save@0000000000000000000000000000000000000000 # v6.1.0
        with:
          path: ${{ runner.temp }}/ci-cache/golangci
          key: go-lint-${{ hashFiles('**/go.sum') }}-${{ github.sha }}
  test:
    steps:
      - name: Restore the Go build cache
        uses: actions/cache/restore@0000000000000000000000000000000000000000 # v6.1.0
        with:
          path: ${{ runner.temp }}/ci-cache/gobuild
          key: go-build-${{ hashFiles('**/go.sum') }}-${{ github.sha }}
          restore-keys: |
            go-build-${{ hashFiles('**/go.sum') }}-
            go-build-
      - run: bash scripts/ci-cache-dir.sh >> "$GITHUB_ENV"
      - run: make test
      - name: Restore an image digest record
        uses: actions/cache/restore@0000000000000000000000000000000000000000 # v6.1.0
        with:
          path: ${{ runner.temp }}/ci-image-digests/toolchain
          key: ci-image-digest-toolchain-${{ github.run_id }}
`

func TestCacheClassProblems_FixtureIsValid(t *testing.T) {
	problems, err := cacheClassProblems([]byte(cacheClassFixture))
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 {
		t.Fatalf("the fixture has problems: %v", problems)
	}
}

func TestCacheClassProblems_CanFail(t *testing.T) {
	testSave := `      - run: make test
      - name: Save the test cache
        uses: actions/cache/save@0000000000000000000000000000000000000000 # v6.1.0
        with:
          path: ${{ runner.temp }}/ci-cache/gobuild
          key: go-build-${{ hashFiles('**/go.sum') }}-${{ github.sha }}
`
	cases := map[string]struct{ old, new, want string }{
		"a class per job, as before #2182":  {"key: go-build-${{ hashFiles('**/go.sum') }}-${{ github.sha }}\n          restore-keys: |\n            go-build-${{ hashFiles('**/go.sum') }}-\n            go-build-\n      - run: bash", "key: go-test-tags-${{ hashFiles('**/go.sum') }}-${{ github.sha }}\n          restore-keys: |\n            go-test-tags-\n      - run: bash", `class "go-test-tags"`},
		"the whole cache root in one entry": {"path: ${{ runner.temp }}/ci-cache/golangci\n          key: go-lint-${{ hashFiles('**/go.sum') }}-${{ github.sha }}\n          restore-keys", "path: ${{ runner.temp }}/ci-cache\n          key: go-lint-${{ hashFiles('**/go.sum') }}-${{ github.sha }}\n          restore-keys", "keeps class go-lint at"},
		"a restore reaching another class":  {"            go-lint-\n", "            go-\n", `from key "go-"`},
		"a second job saving go-build":      {"      - run: make test\n", testSave, "only job lint saves"},
		"a save with no trim before it":     {"      - run: scripts/in-toolchain-image.sh \"$TOOLCHAIN_IMAGE\" \"sh scripts/ci-cache-trim.sh '$CI_CACHE_START' /cache/gobuild /cache/golangci\"\n", "", "before scripts/ci-cache-trim.sh trims it"},
		"a class nobody saves":              {"Save the golangci-lint cache (main)\n        uses: actions/cache/save@", "Save the golangci-lint cache (main)\n        uses: actions/cache/restore@", "class go-lint is saved by 0 steps"},
		"a Go job restoring no build cache": {"  test:\n    steps:\n      - name: Restore the Go build cache\n        uses: actions/cache/restore@", "  test:\n    steps:\n      - name: Restore the Go build cache\n        uses: actions/checkout@", "job test points its stages at the Go caches without restoring go-build"},
		"the combined cache action":         {"  test:\n    steps:\n      - name: Restore the Go build cache\n        uses: actions/cache/restore@", "  test:\n    steps:\n      - name: Restore the Go build cache\n        uses: actions/cache@", "combined actions/cache"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(cacheClassFixture, c.old) {
				t.Fatalf("the fixture lacks %q", c.old)
			}
			body := strings.Replace(cacheClassFixture, c.old, c.new, 1)
			problems, err := cacheClassProblems([]byte(body))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, c.want) }) {
				t.Fatalf("want a problem containing %q, got %v", c.want, problems)
			}
		})
	}
}
