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

package buildgates

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// freeDiskKeptJobs are the ci.yml jobs that keep "Free the runner's disk"
// (#2131): the image builds, the integration and soak jobs, and the lint
// jobs whose image and caches come near a hosted runner's free space. The
// unit legs (coverage, coverage-merge, coverage-fts, test-clusterproof) and
// the FIPS shards load the toolchain image and small caches only, so they
// fit a hosted runner's free space and do not carry the step.
var freeDiskKeptJobs = []string{
	"clusterproof-soak",
	"image",
	"integration-cluster",
	"integration-features",
	"integration-image",
	"integration-standalone",
	// #2155: builds the arm64 integration image, then runs the stack.
	"integration-standalone-arm64",
	"lint",
	"lint-gates",
	// #2694: the toolchain image and the vet sweeps' Go build cache.
	"lint-sweeps",
	"publish",
	"soak",
	"test-tags",
	"toolchain",
}

// freeDiskAvailProbe is the free-space reading the step gates its rm on.
const freeDiskAvailProbe = "df --output=avail -B1G /"

// freeDiskRm is the removal the step makes when free space is short.
const freeDiskRm = "sudo rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /opt/hostedtoolcache/CodeQL"

type freeDiskStep struct {
	Name string            `yaml:"name"`
	If   string            `yaml:"if"`
	Run  string            `yaml:"run"`
	Env  map[string]string `yaml:"env"`
}

type freeDiskWorkflow struct {
	Jobs map[string]struct {
		Steps []freeDiskStep `yaml:"steps"`
	} `yaml:"jobs"`
}

func parseFreeDiskWorkflow(t *testing.T, body []byte) freeDiskWorkflow {
	t.Helper()
	var wf freeDiskWorkflow
	if err := gocodecyaml.New[freeDiskWorkflow]().Unmarshal(body, &wf); err != nil {
		t.Fatalf("parse workflow: %v", err)
	}
	return wf
}

// freeDiskStepProblems returns what is wrong with one job's free-disk step:
// it must run on hosted runners only, state its need and margin in GiB,
// read the free space, remove the SDKs only under need + margin, and print
// df before and after either way.
func freeDiskStepProblems(job string, s freeDiskStep) []string {
	var p []string
	if !strings.Contains(s.If, "runner.environment == 'github-hosted'") {
		p = append(p, job+": the step does not run on hosted runners only")
	}
	for _, k := range []string{"NEED_GIB", "MARGIN_GIB"} {
		n, err := strconv.Atoi(s.Env[k])
		if err != nil || n <= 0 {
			p = append(p, job+": env "+k+" is not a positive number of GiB")
		}
	}
	probe := strings.Index(s.Run, freeDiskAvailProbe)
	gate := strings.Index(s.Run, `if [ "$avail" -lt "$want" ]; then`)
	rm := strings.Index(s.Run, freeDiskRm)
	fi := strings.LastIndex(s.Run, "\nfi\n")
	switch {
	case probe < 0:
		p = append(p, job+": the step does not read "+freeDiskAvailProbe)
	case !strings.Contains(s.Run, "want=$((NEED_GIB + MARGIN_GIB))"):
		p = append(p, job+": the step's threshold is not NEED_GIB + MARGIN_GIB")
	case gate < 0 || rm < 0 || fi < 0 || !(probe < gate && gate < rm && rm < fi):
		p = append(p, job+": the rm does not run only when free space is under the threshold")
	default:
		if !strings.Contains(s.Run[:gate], "df -h /") || !strings.Contains(s.Run[fi:], "df -h /") {
			p = append(p, job+": the step does not print df before and after")
		}
	}
	if strings.Count(s.Run, "sudo rm") != 1 {
		p = append(p, job+": the step removes outside its one gated rm")
	}
	return p
}

// freeDiskProblems checks every free-disk step in the workflow and that the
// jobs carrying one are exactly freeDiskKeptJobs.
func freeDiskProblems(wf freeDiskWorkflow) []string {
	var p []string
	var jobs []string
	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			if s.Name != freeDiskStepName {
				continue
			}
			jobs = append(jobs, name)
			p = append(p, freeDiskStepProblems(name, s)...)
		}
	}
	slices.Sort(jobs)
	if !slices.Equal(jobs, freeDiskKeptJobs) {
		p = append(p, "jobs with the free-disk step: "+strings.Join(jobs, ",")+"; want "+strings.Join(freeDiskKeptJobs, ","))
	}
	slices.Sort(p)
	return p
}

func TestCIFreeDisk_GatedInTheJobsThatNeedIt(t *testing.T) {
	wf := parseFreeDiskWorkflow(t, readCIWorkflowBytes(t))
	for _, problem := range freeDiskProblems(wf) {
		t.Error(problem)
	}
}

// The step's pre-#2131 shape, an unconditional rm, fails the gate.
func TestCIFreeDisk_UngatedStepFails(t *testing.T) {
	const fixture = `
jobs:
  docker-build:
    steps:
      - name: Free the runner's disk
        if: runner.environment == 'github-hosted'
        run: |
          sudo rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /opt/hostedtoolcache/CodeQL
          df -h /
  coverage:
    steps:
      - name: Free the runner's disk
        if: runner.environment == 'github-hosted'
        run: |
          sudo rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /opt/hostedtoolcache/CodeQL
          df -h /
`
	p := freeDiskProblems(parseFreeDiskWorkflow(t, []byte(fixture)))
	for _, want := range []string{
		"docker-build: env NEED_GIB is not a positive number of GiB",
		"docker-build: the step does not read " + freeDiskAvailProbe,
		"coverage: env MARGIN_GIB is not a positive number of GiB",
		"jobs with the free-disk step: coverage,docker-build; want " + strings.Join(freeDiskKeptJobs, ","),
	} {
		if !slices.Contains(p, want) {
			t.Errorf("problem %q not reported; got %q", want, p)
		}
	}
}

// Runs each kept job's step under the runner's bash with a stub df and sudo:
// the rm runs below need + margin, not at or above it, and df -h prints
// before and after either way.
func TestCIFreeDisk_StepRemovesOnlyWhenShort(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Fatalf("bash: %v", err)
	}
	wf := parseFreeDiskWorkflow(t, readCIWorkflowBytes(t))
	bin := t.TempDir()
	stubs := map[string]string{
		"df":   "#!/bin/sh\ncase \"$*\" in\n  *--output=avail*) printf 'Avail\\n  %s\\n' \"$FAKE_AVAIL\" ;;\n  *) echo \"df-h-stub $*\" ;;\nesac\n",
		"sudo": "#!/bin/sh\necho \"$*\" >> \"$SUDO_LOG\"\n",
	}
	for name, body := range stubs {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, job := range freeDiskKeptJobs {
		var step *freeDiskStep
		for i, s := range wf.Jobs[job].Steps {
			if s.Name == freeDiskStepName {
				step = &wf.Jobs[job].Steps[i]
			}
		}
		if step == nil {
			t.Errorf("%s: no %q step", job, freeDiskStepName)
			continue
		}
		need, _ := strconv.Atoi(step.Env["NEED_GIB"])
		margin, _ := strconv.Atoi(step.Env["MARGIN_GIB"])
		script := filepath.Join(t.TempDir(), "step.sh")
		if err := os.WriteFile(script, []byte(step.Run), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			avail  int
			remove bool
		}{
			{need + margin - 1, true},
			{need + margin, false},
			{need + margin + 30, false},
		} {
			log := filepath.Join(t.TempDir(), "sudo.log")
			cmd := exec.Command(bash, "--noprofile", "--norc", "-eo", "pipefail", script)
			cmd.Env = append(os.Environ(),
				"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"FAKE_AVAIL="+strconv.Itoa(tc.avail),
				"SUDO_LOG="+log,
				"NEED_GIB="+step.Env["NEED_GIB"],
				"MARGIN_GIB="+step.Env["MARGIN_GIB"],
			)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Errorf("%s avail=%d: step failed: %v\n%s", job, tc.avail, err, out)
				continue
			}
			_, statErr := os.Stat(log)
			if removed := statErr == nil; removed != tc.remove {
				t.Errorf("%s avail=%dG need+margin=%dG: removed=%v, want %v\n%s", job, tc.avail, need+margin, removed, tc.remove, out)
			}
			if n := strings.Count(string(out), "df-h-stub -h /"); n != 2 {
				t.Errorf("%s avail=%d: df -h / printed %d times, want 2 (before and after)\n%s", job, tc.avail, n, out)
			}
		}
	}
}
