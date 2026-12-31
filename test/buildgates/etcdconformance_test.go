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
	"os/exec"
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// `make test` runs the etcd conformance module's unit tests (#2209). A scoped
// run does not: CI has a job of its own for them.
func TestMakeTest_RunsTheEtcdConformanceModule(t *testing.T) {
	t.Parallel()
	const run = "cd test/etcdconformance && go test -race"
	if dry := mustMake(t, exec.Command("make", "-n", "test")); strings.Count(dry, run) != 1 {
		t.Errorf("make test runs %q %d times, want once", run, strings.Count(dry, run))
	}
	if dry := mustMake(t, exec.Command("make", "-n", "test"), "GO_TEST_PKGS=./pkg/engine"); strings.Contains(dry, run) {
		t.Errorf("make test GO_TEST_PKGS=./pkg/engine runs %q", run)
	}
}

// The test-etcdconformance job's time limit covers both attempts of its image
// download at their own limits and still leaves the tests their time (#2209).
func TestCI_EtcdConformanceJobLimitCoversItsRetry(t *testing.T) {
	t.Parallel()
	const testMinutes = 20
	type workflow struct {
		Jobs map[string]struct {
			TimeoutMinutes string       `yaml:"timeout-minutes"`
			Steps          []digestStep `yaml:"steps"`
		} `yaml:"jobs"`
	}
	var wf workflow
	if err := gocodecyaml.New[workflow]().Unmarshal(readCIWorkflowBytes(t), &wf); err != nil {
		t.Fatalf("parse ci.yml: %v", err)
	}
	job := wf.Jobs["test-etcdconformance"]
	limit, err := strconv.Atoi(job.TimeoutMinutes)
	if err != nil {
		t.Fatalf("test-etcdconformance's timeout-minutes: %v", err)
	}
	downloads, attempts := 0, 0
	for _, s := range job.Steps {
		if !strings.HasPrefix(s.Uses, downloadArtifactAction) {
			continue
		}
		n := itStepLimit(s)
		if n == 0 {
			t.Errorf("%q has no step time limit", s.Name)
		}
		downloads += n
		attempts++
	}
	if attempts != 2 {
		t.Errorf("the job has %d download attempts, want 2", attempts)
	}
	if limit < downloads+testMinutes {
		t.Errorf("the job may take %d minutes, want at least %d: %d for its downloads and %d for the tests",
			limit, downloads+testMinutes, downloads, testMinutes)
	}
}
