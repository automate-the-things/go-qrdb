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

//go:build clusterproof && clusterproof_container

package soak

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/clusterproof/nemesis"
)

// envExitImage carries the image the exit test's containers run: the fault
// image `make cluster-proof-exit` has just built, which has sh, sleep and tail.
const envExitImage = "CLUSTERPROOF_FAULT_IMAGE"

// TestContainerExitEndsTheRun is #3854 against a real container runtime: a
// container the test kills, and one the kernel kills for lack of memory, end
// the run, and the verdict tells the two apart. Without an image there is
// nothing to prove, and that is a failure, not a skip.
func TestContainerExitEndsTheRun(t *testing.T) {
	image := os.Getenv(envExitImage)
	if image == "" {
		t.Fatalf("%s names no image: run make cluster-proof-exit", envExitImage)
	}
	for name, tc := range map[string]struct {
		script string
		kill   bool
		oom    bool
	}{
		"killed by the test":        {script: "exec sleep 600", kill: true},
		"killed for lack of memory": {script: "sleep 5; exec tail /dev/zero", oom: true},
	} {
		t.Run(name, func(t *testing.T) {
			started := time.Now()
			victim := startContainer(t, image, tc.script)

			kv := newFakeKV()
			kv.delay = 50 * time.Millisecond
			o := testOptions(t, kv, nil)
			o.Duration = 2 * time.Minute
			o.Targets["n1"] = containerTarget(t, "n1", startContainer(t, image, "exec sleep 600"))
			o.Targets["n2"] = containerTarget(t, "n2", victim)
			killed := make(chan struct{})
			if tc.kill {
				time.AfterFunc(5*time.Second, func() {
					defer close(killed)
					docker(t, "kill", victim)
				})
			} else {
				close(killed)
			}

			res, err := Run(t.Context(), o)
			elapsed := time.Since(started)
			<-killed
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if elapsed > time.Minute {
				t.Errorf("the run ended %v after the container started, want soon after its exit", elapsed)
			}
			chk, err := Check(o.Bundle, CheckOptions{Checkers: o.Checkers})
			if err != nil {
				t.Fatalf("Check: %v", err)
			}
			for from, v := range map[string]Verdict{"run": res.Verdict, "check": chk.Verdict} {
				if v.Outcome != OutcomeInvalid || len(v.Exits) != 1 {
					t.Fatalf("%s: %s, exits %+v, reasons %q, want invalid with n2's exit alone", from, v.Outcome, v.Exits, v.Reasons)
				}
				e := v.Exits[0]
				if e.Node != "n2" || e.ExitCode != 137 || e.OOMKilled != tc.oom {
					t.Errorf("%s: exit = %+v, want n2, exit code 137, out of memory %v", from, e, tc.oom)
				}
				ended, err := time.Parse(time.RFC3339Nano, e.FinishedAt)
				if err != nil || ended.Before(started.Add(-time.Minute)) || ended.After(time.Now().Add(time.Minute)) {
					t.Errorf("%s: end time %q (%v), want one within the run", from, e.FinishedAt, err)
				}
				if !hasReason(v, "node n2 exited by itself at "+e.FinishedAt+": exit code 137") {
					t.Errorf("%s: reasons %q do not name n2's exit", from, v.Reasons)
				}
			}
		})
	}
}

// startContainer runs script in a container capped at 64 MB without swap and
// removes the container when the test ends.
func startContainer(t *testing.T, image, script string) string {
	t.Helper()
	name := "clusterproof-exit-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	t.Cleanup(func() { docker(t, "rm", "-f", name) })
	docker(t, "run", "-d", "--name", name, "--network", "none", "--memory", "64m", "--memory-swap", "64m",
		"--entrypoint", "sh", image, "-c", script)
	return name
}

// containerTarget reaches container the way scripts/cluster-proof-ci.sh does.
func containerTarget(t *testing.T, node, container string) nemesis.Target {
	t.Helper()
	target, err := nemesis.NewRemoteTarget(nemesis.RemoteConfig{
		Node:    node,
		Vars:    map[string]string{"container": container},
		Exec:    []string{"docker", "exec", "{{.Vars.container}}", nemesis.ArgvElement},
		Signal:  []string{"docker", "kill", "--signal={{.Signal}}", "{{.Vars.container}}"},
		Restart: []string{"docker", "start", "{{.Vars.container}}"},
		State:   []string{"docker", "inspect", "--type", "container", "--format", "{{stateFormat}}", "{{.Vars.container}}"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return target
}

// docker runs one docker command. It reports a failure with Errorf, so a
// timer's goroutine may call it.
func docker(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := (nemesis.CommandRunner{}).Run(ctx, append([]string{"docker"}, args...)); err != nil {
		t.Errorf("docker %v: %v\n%s", args, err, out)
	}
}
