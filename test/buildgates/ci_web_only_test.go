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

// The web-only path (owner order via the Tenant Agent 20:53Z 11-30): a pull
// request whose every changed file is docs, markdown, the GUI frontend
// (cmd/qrdb/frontend/) or the TypeScript SDK (sdk/typescript/), and none of
// them a TypeScript file a Go test reads, runs the PR tier and the web tier
// (test-typescript) and skips the Go, integration, coverage and fips jobs.
//
// Each property below is one edit from going false without anything else
// noticing:
//
//   - preflight's diff step deciding web_only on a file set it must not
//     (TestPreflightWebOnly runs the step itself);
//   - a job joining or leaving the web-only skip set, test-typescript or a
//     PR-tier job among them (TestWebOnlySkipSet);
//   - a CI Go job embedding a frontend build, so a frontend change could
//     break it on a run that skipped it;
//   - a Go test starting to read a TypeScript file WEB_GO_PATTERN does not
//     cover, so a web-only PR could break it unseen
//     (TestGoTestsReadingTypeScriptAreNotWebOnly).

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// webOnlyRead is the term every job (or step) the web-only path skips
// carries in its `if:`.
const webOnlyRead = "needs.preflight.outputs.web_only != 'true'"

// webOnlySkipJobs are the jobs in ci-gate's needs a web-only pull request
// skips: every Go, integration, coverage and fips job.
var webOnlySkipJobs = []string{
	"image", "coverage", "coverage-merge", "test-clusterproof", "coverage-fts", "test-tags", "test-sdk",
	"integration-cluster", "integration-standalone", "integration-features", "fips",
}

// webOnlyRunJobs are the jobs whose `if:` must never read web_only: a
// web-only pull request runs them as any other does (soak and
// clusterproof-soak have their own selection).
var webOnlyRunJobs = []string{
	"preflight", "row", "docker-build", "lint", "lint-gates", "test-typescript", "signatures", "soak", "clusterproof-soak",
	"template-harness",
}

// goTestsReadingTypeScript pins every Go test file outside test/buildgates
// that reads a TypeScript-side file, to the repository paths it reads.
// Changing one of those paths is not web-only: WEB_GO_PATTERN must match it.
var goTestsReadingTypeScript = map[string][]string{
	"cmd/qrdb/wails_binding_parity_test.go": {
		"sdk/typescript/src/wails.ts",
		"sdk/typescript/src/rest.ts",
		"cmd/qrdb/frontend/e2e/fixtures/wails-mock.ts",
	},
	"cmd/qrdb/bindings_users_test.go":  {"sdk/typescript/src/wails.ts"},
	"cmd/qrdb/bindings_groups_test.go": {"sdk/typescript/src/wails.ts"},
	"pkg/api/rest/database_info_wire_contract_test.go": {
		"sdk/typescript/test/fixtures/rest-database-info.json",
	},
	"pkg/api/rest/database_raft_request_wire_contract_test.go": {
		"sdk/typescript/test/fixtures/rest-database-raft-request.json",
	},
}

func TestPreflightWebOnly(t *testing.T) {
	cases := map[string]struct {
		files, rc string
		extra     []string
		webOnly   string
		docsOnly  string
	}{
		"a frontend file":                      {files: "cmd/qrdb/frontend/src/App.svelte\n", rc: "0", webOnly: "true", docsOnly: "false"},
		"the SDK and a doc":                    {files: "sdk/typescript/src/client.ts\ndocs/gui/x.md\n", rc: "0", webOnly: "true", docsOnly: "false"},
		"markdown alone":                       {files: "README.md\n", rc: "0", webOnly: "false", docsOnly: "true"},
		"the frontend and Go":                  {files: "cmd/qrdb/frontend/src/App.svelte\npkg/x/x.go\n", rc: "0", webOnly: "false", docsOnly: "false"},
		"the Wails client":                     {files: "sdk/typescript/src/wails.ts\n", rc: "0", webOnly: "false", docsOnly: "false"},
		"the REST client":                      {files: "sdk/typescript/src/rest.ts\n", rc: "0", webOnly: "false", docsOnly: "false"},
		"a wire fixture":                       {files: "sdk/typescript/test/fixtures/rest-database-info.json\n", rc: "0", webOnly: "false", docsOnly: "false"},
		"the Wails mock":                       {files: "cmd/qrdb/frontend/e2e/fixtures/wails-mock.ts\n", rc: "0", webOnly: "false", docsOnly: "false"},
		"a frontend file and the Wails client": {files: "cmd/qrdb/frontend/src/App.svelte\nsdk/typescript/src/wails.ts\n", rc: "0", webOnly: "false", docsOnly: "false"},
		"a failed diff":                        {files: "cmd/qrdb/frontend/src/App.svelte\n", rc: "1", webOnly: "false", docsOnly: "false"},
		"an empty list":                        {files: "", rc: "0", webOnly: "false", docsOnly: "false"},
		"a push":                               {files: "cmd/qrdb/frontend/src/App.svelte\n", rc: "0", extra: []string{"EVENT=push"}, webOnly: "false", docsOnly: "false"},
		"ci:full":                              {files: "cmd/qrdb/frontend/src/App.svelte\n", rc: "0", extra: []string{"CI_FULL_LABEL=true"}, webOnly: "false", docsOnly: "false"},
		"an empty web pattern":                 {files: "cmd/qrdb/frontend/src/App.svelte\n", rc: "0", extra: []string{"WEB_ONLY_PATTERN="}, webOnly: "false", docsOnly: "false"},
		"an empty Go-read pattern":             {files: "cmd/qrdb/frontend/src/App.svelte\n", rc: "0", extra: []string{"WEB_GO_PATTERN="}, webOnly: "false", docsOnly: "false"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out, stdout := runPreflight(t, tc.files, tc.rc, tc.extra...)
			lines := strings.Split(out, "\n")
			for _, want := range []string{"web_only=" + tc.webOnly, "docs_only=" + tc.docsOnly} {
				if !slices.Contains(lines, want) {
					t.Errorf("GITHUB_OUTPUT lacks %q:\n%s\nstdout:\n%s", want, out, stdout)
				}
			}
		})
	}
}

// webOnlyProblems lists every way ci.yml's web-only path differs from the
// pinned skip set.
func webOnlyProblems(wf ciWorkflow) []string {
	var problems []string
	gateNeeds := needsList(wf.Jobs[ciGateJob].Needs)
	if len(gateNeeds) == 0 {
		return append(problems, ciGateJob+" lists no needs: there is no skip set to check")
	}
	var skips []string
	for _, name := range gateNeeds {
		if strings.Contains(wf.Jobs[name].If, webOnlyRead) {
			skips = append(skips, name)
		}
	}
	want := slices.Clone(webOnlySkipJobs)
	sort.Strings(skips)
	sort.Strings(want)
	if !slices.Equal(skips, want) {
		problems = append(problems, "the jobs a web-only pull request skips are "+strings.Join(skips, ",")+
			"; want "+strings.Join(want, ","))
	}
	for _, name := range webOnlyRunJobs {
		job, found := wf.Jobs[name]
		if !found {
			problems = append(problems, "job "+name+" is not in ci.yml")
			continue
		}
		if strings.Contains(job.If, "web_only") {
			problems = append(problems, "job "+name+"'s `if:` reads web_only: a web-only pull request must run it")
		}
	}
	gosec := false
	for _, s := range wf.Jobs["lint"].Steps {
		if strings.Contains(s.Run, "make gosec gosec-sdk") {
			gosec = true
			if !strings.Contains(s.If, webOnlyRead) {
				problems = append(problems, "lint's gosec step does not read web_only: a web-only pull request would scan unchanged Go")
			}
		}
	}
	if !gosec {
		problems = append(problems, "lint has no gosec step")
	}
	if got := tierCondition(wf.Jobs["test-typescript"].If); got != webTierIf {
		problems = append(problems, "test-typescript's `if:` is "+strconv.Quote(got)+", not the web-tier condition "+strconv.Quote(webTierIf))
	}
	run, _, ok := gateScript(wf)
	if !ok {
		return append(problems, "ci.yml has no "+ciGateJob+" step defining check()")
	}
	if c := gateChecks(run)["test-typescript"]; c.tier != tierWeb {
		problems = append(problems, ciGateJob+" tags test-typescript "+strconv.Quote(c.tier)+", not web")
	}
	for _, tag := range strings.Fields(wf.Env["GO_BUILD_TAGS"]) {
		if tag == "desktop" || tag == "qrdbd_webui" {
			problems = append(problems, "GO_BUILD_TAGS holds "+tag+": a CI Go job embeds a frontend build, so a web-only pull request may not skip it")
		}
	}
	if wf.Env["GO_BUILD_TAGS"] == "" {
		problems = append(problems, "ci.yml has no GO_BUILD_TAGS: nothing proves no CI Go job embeds a frontend build")
	}
	return problems
}

func TestWebOnlySkipSet(t *testing.T) {
	for _, p := range webOnlyProblems(readCIWorkflow(t)) {
		t.Error(p)
	}
}

// TestWebOnlySkipSet_CanFail proves the skip-set check reddens (go-qrdb#500).
func TestWebOnlySkipSet_CanFail(t *testing.T) {
	cases := map[string]struct {
		job    string
		mutate func(string) string
		want   string
	}{
		"test-typescript reads web_only": {"test-typescript",
			func(s string) string { return s + " && " + webOnlyRead },
			"job test-typescript's `if:` reads web_only"},
		"coverage does not read web_only": {"coverage",
			func(s string) string { return strings.Replace(s, webOnlyRead+" && ", "", 1) },
			"the jobs a web-only pull request skips are"},
		// #1860: integration-features runs one feature per matrix job; the
		// job-level `if:` is what skips every one of them on a web-only PR.
		"per-feature integration jobs do not read web_only": {"integration-features",
			func(s string) string { return strings.Replace(s, webOnlyRead+" && ", "", 1) },
			"the jobs a web-only pull request skips are"},
		"integration-cluster does not read web_only": {"integration-cluster",
			func(s string) string { return strings.Replace(s, webOnlyRead+" && ", "", 1) },
			"the jobs a web-only pull request skips are"},
		"integration-standalone does not read web_only": {"integration-standalone",
			func(s string) string { return strings.Replace(s, webOnlyRead+" && ", "", 1) },
			"the jobs a web-only pull request skips are"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			wf := readCIWorkflow(t)
			job := wf.Jobs[tc.job]
			before := job.If
			job.If = tc.mutate(job.If)
			if job.If == before {
				t.Fatalf("the mutation left %s's `if:` unchanged; the case would test nothing", tc.job)
			}
			wf.Jobs[tc.job] = job
			p := webOnlyProblems(wf)
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, tc.want) }) {
				t.Fatalf("want a problem containing %q, got %q", tc.want, p)
			}
		})
	}
}

// typeScriptRead matches a Go test line that reads a TypeScript-side file.
var typeScriptRead = regexp.MustCompile(`"typescript"|sdk/typescript/|frontend/e2e`)

func TestGoTestsReadingTypeScriptAreNotWebOnly(t *testing.T) {
	root := repoRoot(t)
	// Read each walked file through a handle scoped to the repository root, not the
	// walked path, so a path swapped during the walk cannot escape it (gosec G122).
	repo, err := os.OpenRoot(root)
	if err != nil {
		t.Fatalf("open the repository root: %v", err)
	}
	defer func() { _ = repo.Close() }()
	found := map[string]bool{}
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "node_modules" || rel == "test/buildgates" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, "_test.go") {
			return nil
		}
		b, err := repo.ReadFile(filepath.FromSlash(rel))
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "//") {
				continue
			}
			if typeScriptRead.MatchString(line) {
				found[rel] = true
				break
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk the repository: %v", err)
	}
	var got, want []string
	for f := range found {
		got = append(got, f)
	}
	for f := range goTestsReadingTypeScript {
		want = append(want, f)
	}
	sort.Strings(got)
	sort.Strings(want)
	if !slices.Equal(got, want) {
		t.Errorf("the Go tests reading a TypeScript-side file are %v; want %v: pin each new one in "+
			"goTestsReadingTypeScript and make WEB_GO_PATTERN in ci.yml match every path it reads", got, want)
	}

	env := readCIWorkflow(t).Env
	webGo, err := regexp.Compile(env["WEB_GO_PATTERN"])
	if err != nil || env["WEB_GO_PATTERN"] == "" {
		t.Fatalf("ci.yml's WEB_GO_PATTERN %q is not a usable regexp: %v", env["WEB_GO_PATTERN"], err)
	}
	webOnly, err := regexp.Compile(env["WEB_ONLY_PATTERN"])
	if err != nil || env["WEB_ONLY_PATTERN"] == "" {
		t.Fatalf("ci.yml's WEB_ONLY_PATTERN %q is not a usable regexp: %v", env["WEB_ONLY_PATTERN"], err)
	}
	for file, paths := range goTestsReadingTypeScript {
		for _, p := range paths {
			if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(p))); err != nil {
				t.Errorf("%s: pinned path %s: %v", file, p, err)
			}
			if !webGo.MatchString(p) {
				t.Errorf("%s reads %s, which WEB_GO_PATTERN does not match: a web-only pull request could break it unseen", file, p)
			}
			if !webOnly.MatchString(p) {
				t.Errorf("%s reads %s, which WEB_ONLY_PATTERN does not match: WEB_GO_PATTERN would guard nothing", file, p)
			}
		}
	}
}
