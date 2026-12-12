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

//go:build linux

package powerloss_test

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// The child test reads its root and fixture from these.
const (
	envChildRoot    = "QRDB_POWERLOSS_TEST_ROOT"
	envChildFixture = "QRDB_POWERLOSS_TEST_FIXTURE"
)

// selfExe names the running executable on Linux.
const selfExe = "/proc/self/exe"

// commitName and commitData are what each fixture commits.
const (
	commitName = "commit"
	commitData = "committed"
)

// childFixtures commit commitData to root/commitName and acknowledge it.
var childFixtures = map[string]func(t *testing.T, root string){
	// missing-dir-sync syncs the new file but never its directory: the
	// create is not durable, so on a power loss the commit is gone.
	"missing-dir-sync": func(t *testing.T, root string) {
		writeFile(t, root, commitName, commitData, true)
	},
	// dir-synced also syncs the directory: the commit survives.
	"dir-synced": func(t *testing.T, root string) {
		writeFile(t, root, commitName, commitData, true)
		mustDir(t, root)
	},
}

// TestPowerlossChild is the child process of runChild, not a test of its
// own: it runs one fixture under FromEnv, or, with no image in the
// environment, runs it and kills itself with SIGKILL as a plain crash test
// would.
func TestPowerlossChild(t *testing.T) {
	root := os.Getenv(envChildRoot)
	if root == "" {
		t.Skip("the child process of the power-loss fixture tests")
	}
	fixture, ok := childFixtures[os.Getenv(envChildFixture)]
	if !ok {
		t.Fatalf("unknown fixture %q", os.Getenv(envChildFixture))
	}
	r := powerloss.FromEnv(t, root)
	fixture(t, root)
	if r == nil {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
}

// runChild runs fixture in a child test process on root with extra added to
// its environment, and reports whether the child died of SIGKILL; any other
// failure fails the test.
func runChild(t *testing.T, root, fixture string, extra ...string) (killed bool) {
	t.Helper()
	// /proc/self/exe is this test binary (the file is linux-only): the child
	// re-executes it with fixed arguments.
	cmd := exec.Command(selfExe, "-test.run=^TestPowerlossChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), envChildRoot+"="+root, envChildFixture+"="+fixture)
	cmd.Env = append(cmd.Env, extra...)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return false
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
			return true
		}
	}
	t.Fatalf("child %s: %v\n%s", fixture, err, out)
	return false
}

// emptyDir removes everything under dir.
func emptyDir(t *testing.T, dir string) {
	t.Helper()
	rt, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt.Close() }()
	des, err := fs.ReadDir(rt.FS(), ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, de := range des {
		if err := rt.RemoveAll(de.Name()); err != nil {
			t.Fatal(err)
		}
	}
}

// commitSurvives is the invariant a crash test checks: the acknowledged
// commit is there with its data.
func commitSurvives(root string) bool {
	data, err := os.ReadFile(filepath.Join(root, commitName)) // #nosec G304 -- a test's own directory
	return err == nil && string(data) == commitData
}

// powerLossChild runs fixture in a child cut at its last sync boundary and
// returns root as the power loss leaves it.
func powerLossChild(t *testing.T, fixture string) string {
	t.Helper()
	root, image := dirs(t)
	if err := os.Mkdir(image, 0o750); err != nil {
		t.Fatal(err) // FromEnv records into the image directory its parent made
	}
	if runChild(t, root, fixture, powerloss.Env(image, 0)...) {
		t.Fatalf("child %s was killed in the run without a cut", fixture)
	}
	last := powerloss.ImageSyncs(t, image)
	if last == 0 {
		t.Fatalf("child %s crossed no sync boundary", fixture)
	}
	emptyDir(t, root)
	if !runChild(t, root, fixture, powerloss.Env(image, last)...) {
		t.Fatalf("child %s was not killed at boundary %d", fixture, last)
	}
	powerloss.Restore(t, root, image)
	return root
}

// TestMissingDirSyncFailsUnderPowerLossOnly shows the harness can fail: the
// fixture that never syncs its directory passes a plain SIGKILL crash test
// and fails under the harness.
func TestMissingDirSyncFailsUnderPowerLossOnly(t *testing.T) {
	root, _ := dirs(t)
	if !runChild(t, root, "missing-dir-sync") {
		t.Fatal("the plain child was not killed")
	}
	if !commitSurvives(root) {
		t.Fatal("the commit is lost after a plain SIGKILL; want it kept by the page cache")
	}

	if commitSurvives(powerLossChild(t, "missing-dir-sync")) {
		t.Fatal("the commit survives a power loss with its directory never synced; want it lost")
	}
}

// TestDirSyncedCommitSurvivesPowerLoss is the control: with the directory
// synced the same commit survives the harness.
func TestDirSyncedCommitSurvivesPowerLoss(t *testing.T) {
	if !commitSurvives(powerLossChild(t, "dir-synced")) {
		t.Fatal("the commit with its directory synced is lost under the harness")
	}
}
