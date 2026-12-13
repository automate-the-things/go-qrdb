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

// The desktop e2e tier exits after its last spec (#2146). `wails dev`, the
// tier's Playwright webServer, starts its frontend watcher (`npm run dev`,
// vite on :5173) in a process group of its own. Playwright's default stop is
// a SIGKILL of the webServer's process group, which leaves the watcher
// running with the dev server's stderr: the run never returned, and the CI
// job sat until its 60-minute timeout cancelled it. Each property below is
// one edit from going false:
//
//   - playwright.desktop.config.ts stops `wails dev` with SIGINT
//     (webServer.gracefulShutdown), so wails kills the app and the watcher
//     itself, and bounds the whole run (globalTimeout);
//   - the Makefile's _test-e2e-desktop runs playwright under
//     `timeout --kill-after`, keeps playwright's exit status, and kills
//     whatever still listens on the tier's ports afterwards.

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	desktopE2ETarget = "_test-e2e-desktop"
	desktopE2EConfig = "cmd/qrdb/frontend/playwright.desktop.config.ts"
	// desktopE2EJobLimit is ci.yml's timeout-minutes for the desktop e2e
	// job: every bound below must fire before it does.
	desktopE2EJobLimit = 60 * time.Minute
)

var (
	// desktopE2ETimeout matches the coreutils timeout wrapping the
	// playwright run: `timeout --kill-after=<d> <d> xvfb-run -a npx playwright test`.
	desktopE2ETimeout = regexp.MustCompile(`\btimeout --kill-after=(\d+[smh]?) (\d+[smh]?) xvfb-run -a npx playwright test --config=playwright\.desktop\.config\.ts`)
	// gracefulShutdownSIGINT matches webServer.gracefulShutdown with SIGINT.
	gracefulShutdownSIGINT = regexp.MustCompile(`(?m)^\s*gracefulShutdown:\s*\{\s*signal:\s*"SIGINT",\s*timeout:\s*[\d_]+\s*\}`)
	// globalTimeoutMinutes matches `globalTimeout: <n> * 60_000`.
	globalTimeoutMinutes = regexp.MustCompile(`(?m)^\s*globalTimeout:\s*(\d+)\s*\*\s*60_000\s*,`)
)

// coreutilsDuration parses a coreutils timeout duration (a number with an
// optional s, m or h suffix; seconds without one).
func coreutilsDuration(s string) (time.Duration, bool) {
	unit := time.Second
	switch {
	case strings.HasSuffix(s, "m"):
		unit = time.Minute
	case strings.HasSuffix(s, "h"):
		unit = time.Hour
	}
	n, err := strconv.Atoi(strings.TrimRight(s, "smh"))
	if err != nil {
		return 0, false
	}
	return time.Duration(n) * unit, true
}

// desktopE2EShutdownProblems lists every way the Makefile recipe of
// _test-e2e-desktop and the desktop Playwright config can leave the run
// hanging after its last spec.
func desktopE2EShutdownProblems(makefile, config string) []string {
	var problems []string
	recipe := strings.Join(makeRecipe(makefile, desktopE2ETarget), "\n")
	if recipe == "" {
		return append(problems, "the Makefile has no recipe for "+desktopE2ETarget)
	}
	m := desktopE2ETimeout.FindStringSubmatch(recipe)
	if m == nil {
		problems = append(problems, desktopE2ETarget+" does not run playwright under `timeout --kill-after=<d> <d> xvfb-run -a npx playwright test`")
	} else {
		kill, okKill := coreutilsDuration(m[1])
		limit, okLimit := coreutilsDuration(m[2])
		switch {
		case !okKill || !okLimit:
			problems = append(problems, desktopE2ETarget+"'s timeout durations "+strconv.Quote(m[1])+" and "+strconv.Quote(m[2])+" do not parse")
		case limit+kill >= desktopE2EJobLimit:
			problems = append(problems, desktopE2ETarget+"'s timeout "+m[2]+" plus --kill-after "+m[1]+
				" is not under the job's "+desktopE2EJobLimit.String()+": the job is cancelled before the target fails")
		}
	}
	if !strings.Contains(recipe, "rc=$$?") || !strings.Contains(recipe, "exit $$rc") {
		problems = append(problems, desktopE2ETarget+" does not keep playwright's exit status (rc=$$? ... exit $$rc): a timeout or a failed spec could pass the target")
	}
	for _, port := range []string{":5173", ":34115"} {
		if !strings.Contains(recipe, "sport = "+port) {
			problems = append(problems, desktopE2ETarget+" does not kill a leftover listener on "+port+" after the run")
		}
	}

	if !gracefulShutdownSIGINT.MatchString(config) {
		problems = append(problems, desktopE2EConfig+" does not stop `wails dev` with webServer.gracefulShutdown { signal: \"SIGINT\" }: "+
			"Playwright's SIGKILL leaves the frontend watcher holding the run")
	}
	g := globalTimeoutMinutes.FindStringSubmatch(config)
	if g == nil {
		problems = append(problems, desktopE2EConfig+" sets no globalTimeout (`globalTimeout: <n> * 60_000,`): a stall ends in a cancelled job, not a message")
	} else if n, err := strconv.Atoi(g[1]); err != nil || time.Duration(n)*time.Minute >= desktopE2EJobLimit {
		problems = append(problems, desktopE2EConfig+"'s globalTimeout of "+g[1]+" minutes is not under the job's "+desktopE2EJobLimit.String())
	} else if m != nil {
		if limit, ok := coreutilsDuration(m[2]); ok && limit <= time.Duration(n)*time.Minute {
			problems = append(problems, desktopE2ETarget+"'s timeout "+m[2]+" does not outlast the globalTimeout of "+g[1]+
				" minutes: Playwright's own message would never be reached")
		}
	}
	return problems
}

func readDesktopE2EFiles(t *testing.T) (makefile, config string) {
	t.Helper()
	root := repoRoot(t)
	mk, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	cfg, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(desktopE2EConfig)))
	if err != nil {
		t.Fatalf("read %s: %v", desktopE2EConfig, err)
	}
	return string(mk), string(cfg)
}

func TestDesktopE2EExitsAfterLastSpec(t *testing.T) {
	for _, p := range desktopE2EShutdownProblems(readDesktopE2EFiles(t)) {
		t.Error(p)
	}
}

// TestDesktopE2EExitsAfterLastSpec_CanFail proves each check reddens.
func TestDesktopE2EExitsAfterLastSpec_CanFail(t *testing.T) {
	cases := map[string]struct {
		makefile func(string) string
		config   func(string) string
		want     string
	}{
		"no timeout around playwright": {
			makefile: func(s string) string {
				return strings.Replace(s, "timeout --kill-after=30s 35m xvfb-run", "xvfb-run", 1)
			},
			want: "does not run playwright under `timeout --kill-after",
		},
		"a timeout past the job limit": {
			makefile: func(s string) string { return strings.Replace(s, "--kill-after=30s 35m", "--kill-after=30s 60m", 1) },
			want:     "is not under the job's",
		},
		"the exit status dropped": {
			makefile: func(s string) string {
				return strings.Replace(s, "\tdone; \\\n\texit $$rc\n", "\tdone; \\\n\texit 0\n", 1)
			},
			want: "does not keep playwright's exit status",
		},
		"no leftover kill on the vite port": {
			makefile: func(s string) string { return strings.Replace(s, "sport = :5173 or ", "", 1) },
			want:     "leftover listener on :5173",
		},
		"Playwright's default SIGKILL": {
			config: func(s string) string {
				return strings.Replace(s, `gracefulShutdown: { signal: "SIGINT", timeout: 30_000 },`, "", 1)
			},
			want: "webServer.gracefulShutdown",
		},
		"a signal other than the pinned SIGINT": {
			config: func(s string) string { return strings.Replace(s, `signal: "SIGINT"`, `signal: "SIGTERM"`, 1) },
			want:   "webServer.gracefulShutdown",
		},
		"no globalTimeout": {
			config: func(s string) string { return strings.Replace(s, "globalTimeout: 30 * 60_000,", "", 1) },
			want:   "sets no globalTimeout",
		},
		"a globalTimeout the Makefile timeout cuts short": {
			config: func(s string) string {
				return strings.Replace(s, "globalTimeout: 30 * 60_000,", "globalTimeout: 40 * 60_000,", 1)
			},
			want: "does not outlast the globalTimeout",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			makefile, config := readDesktopE2EFiles(t)
			mk, cfg := makefile, config
			if tc.makefile != nil {
				mk = tc.makefile(makefile)
			}
			if tc.config != nil {
				cfg = tc.config(config)
			}
			if mk == makefile && cfg == config {
				t.Fatal("the mutation changed nothing; the case would test nothing")
			}
			p := desktopE2EShutdownProblems(mk, cfg)
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, tc.want) }) {
				t.Fatalf("want a problem containing %q, got %q", tc.want, p)
			}
		})
	}
}
