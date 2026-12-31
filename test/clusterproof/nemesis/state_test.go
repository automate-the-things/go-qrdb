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

//go:build clusterproof

package nemesis

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"text/template"
	"time"
)

const oomInspect = `[
    {
        "Id": "f00d",
        "State": {
            "Status": "exited",
            "Running": false,
            "Paused": false,
            "OOMKilled": true,
            "Dead": false,
            "Pid": 0,
            "ExitCode": 137,
            "Error": "",
            "StartedAt": "2026-12-31T00:40:00.1Z",
            "FinishedAt": "2026-12-31T01:05:20.5Z"
        },
        "Name": "/clusterproof-node-1"
    }
]
`

func TestRemoteTargetStateReadsTheContainer(t *testing.T) {
	ended := time.Date(2026, 12, 31, 1, 5, 20, 500_000_000, time.UTC)
	oom := ServerState{ExitCode: 137, OOMKilled: true, FinishedAt: ended}
	for name, tc := range map[string]struct {
		out  string
		want ServerState
	}{
		"killed for lack of memory": {oomInspect, oom},
		"a transport's warnings around the array": {
			"Warning: Permanently added 'db1' to the list of known hosts.\n" + oomInspect + "Connection to db1 closed.\n", oom,
		},
		"exited by itself": {
			`[{"State":{"Running":false,"OOMKilled":false,"ExitCode":2,"Error":"boom","FinishedAt":"2026-12-31T01:05:20.5Z"}}]`,
			ServerState{ExitCode: 2, FinishedAt: ended, Error: "boom"},
		},
		"running": {
			`[{"State":{"Running":true,"OOMKilled":false,"ExitCode":0,"FinishedAt":"0001-01-01T00:00:00Z"}}]`,
			ServerState{Running: true},
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := &fakeRunner{out: []byte(tc.out)}
			cfg := sshConfig(r)
			cfg.State = []string{"ssh", "{{.Vars.host}}", "--", "docker", "inspect", "--type", "container", "{{.Vars.container}}"}
			rt, err := NewRemoteTarget(cfg)
			if err != nil {
				t.Fatal(err)
			}
			got, err := rt.State(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("State = %+v, want %+v", got, tc.want)
			}
			if want := [][]string{{"ssh", "db1.example.com", "--", "docker", "inspect", "--type", "container", "qrdb-1"}}; !reflect.DeepEqual(r.runs, want) {
				t.Fatalf("runs = %q\nwant %q", r.runs, want)
			}
		})
	}
}

// TestRemoteTargetStateRefusesWhatItCannotRead: an answer that does not say
// how the server ended is an error, never a running server or an exit code 0.
func TestRemoteTargetStateRefusesWhatItCannotRead(t *testing.T) {
	for name, tc := range map[string]struct{ out, want string }{
		"nothing":               {"", "no JSON array"},
		"an error line":         {"Error: No such container: qrdb-1\n", "no JSON array"},
		"truncated":             {`[{"State":{"Running":true`, "malformed JSON"},
		"no container":          {"[]", "described 0 containers"},
		"two containers":        {`[{"State":{"Running":true}},{"State":{"Running":true}}]`, "described 2 containers"},
		"an image":              {`[{"Id":"sha256:1"}]`, "no State.Running"},
		"no exit code":          {`[{"State":{"Running":false,"OOMKilled":false,"FinishedAt":"2026-12-31T01:05:20Z"}}]`, "no State.ExitCode"},
		"no out-of-memory flag": {`[{"State":{"Running":false,"ExitCode":137,"FinishedAt":"2026-12-31T01:05:20Z"}}]`, "State.OOMKilled"},
		"no end time":           {`[{"State":{"Running":false,"ExitCode":137,"OOMKilled":true}}]`, "State.FinishedAt"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := sshConfig(&fakeRunner{out: []byte(tc.out)})
			cfg.State = []string{"state"}
			rt, err := NewRemoteTarget(cfg)
			if err != nil {
				t.Fatal(err)
			}
			st, err := rt.State(context.Background())
			var se *StateError
			if !errors.As(err, &se) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("State = %+v, %v, want a StateError naming %q", st, err, tc.want)
			}
		})
	}
}

func TestRemoteTargetStateFailures(t *testing.T) {
	cfg := sshConfig(&fakeRunner{err: errBoom})
	rt, err := NewRemoteTarget(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.State(context.Background()); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("State without a command = %v, want ErrUnsupported", err)
	}
	cfg.State = []string{"state"}
	if rt, err = NewRemoteTarget(cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.State(context.Background()); !errors.Is(err, errBoom) {
		t.Fatalf("State with a failing command = %v, want errBoom", err)
	}
	cfg.State = []string{"state", "{{.Vars.absent}}"}
	if _, err := NewRemoteTarget(cfg); err == nil {
		t.Fatal("NewRemoteTarget accepted a state template with an unknown variable")
	}
}

// stopsOf is what a fault says about each of n1 to n3.
// TestStateErrorsHoldNoOutput: the soak writes a failed read into its bundle,
// so the error names the node, the command and its exit status, and nothing
// the command printed.
func TestStateErrorsHoldNoOutput(t *testing.T) {
	const secret = "S3CRET"
	for name, tc := range map[string]struct {
		script string
		want   []string
	}{
		"a failed command":  {"echo " + secret + "; echo " + secret + " >&2; exit 3", []string{"n1", "sh -c", "exit status 3"}},
		"malformed JSON":    {`echo '[{"` + secret + `":]'`, []string{"n1", "malformed JSON"}},
		"a malformed value": {`echo '[{"State":{"Running":false,"FinishedAt":"` + secret + `"}}]'`, []string{"n1", "malformed JSON"}},
		"no JSON":           {"echo " + secret, []string{"n1", "no JSON array"}},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := sshConfig(nil)
			cfg.Node, cfg.Runner = "n1", nil
			script := filepath.Join(t.TempDir(), "state.sh")
			if err := os.WriteFile(script, []byte(tc.script), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg.State = []string{"sh", "-c", ". " + script}
			rt, err := NewRemoteTarget(cfg)
			if err != nil {
				t.Fatal(err)
			}
			_, err = rt.State(context.Background())
			if err == nil {
				t.Fatal("State succeeded")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %q", err, want)
				}
			}
			for e := err; e != nil; e = errors.Unwrap(e) {
				if strings.Contains(e.Error(), secret) {
					t.Errorf("error %q holds the command's output", e)
				}
			}
		})
	}
}

// TestStateFormatPrintsWhatTheReaderNeeds renders stateFormat as the runtime
// does: the reader understands it, and no other field is printed.
func TestStateFormatPrintsWhatTheReaderNeeds(t *testing.T) {
	tmpl, err := NewTemplate("state", []string{"{{stateFormat}}"})
	if err != nil {
		t.Fatal(err)
	}
	argv, err := tmpl.Render(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	format, err := template.New("docker").Funcs(template.FuncMap{"json": func(v any) (string, error) {
		b, err := json.Marshal(v)
		return string(b), err
	}}).Parse(argv[0])
	if err != nil {
		t.Fatal(err)
	}
	container := map[string]any{
		"Config": map[string]any{"Env": []string{"TOKEN=S3CRET"}},
		"State": map[string]any{
			"Running": false, "ExitCode": 137, "OOMKilled": true, "FinishedAt": "2026-12-31T01:05:20Z", "Error": `a "quoted" reason`,
			"Health": map[string]any{"Log": "S3CRET"},
		},
	}
	var out strings.Builder
	if err := format.Execute(&out, container); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "S3CRET") {
		t.Fatalf("the format prints more than the reader needs: %s", out.String())
	}
	cfg := sshConfig(&fakeRunner{out: []byte(out.String())})
	cfg.State = []string{"state"}
	rt, err := NewRemoteTarget(cfg)
	if err != nil {
		t.Fatal(err)
	}
	got, err := rt.State(context.Background())
	want := ServerState{ExitCode: 137, OOMKilled: true, FinishedAt: time.Date(2026, 12, 31, 1, 5, 20, 0, time.UTC), Error: `a "quoted" reason`}
	if err != nil || got != want {
		t.Fatalf("State = %+v, %v, want %+v", got, err, want)
	}
}

func stopsOf(t *testing.T, n Nemesis) [3]bool {
	t.Helper()
	s, ok := n.(Stopper)
	if !ok {
		t.Fatalf("%s is no Stopper", n.Name())
	}
	var held [3]bool
	for i, node := range []string{"n1", "n2", "n3"} {
		held[i], _ = s.Stops(node)
	}
	return held
}

func TestKillLeaderHoldsOnlyTheNodeItKilled(t *testing.T) {
	ctx := context.Background()
	targets := []Target{newRestarter("n1"), newRestarter("n2"), newRestarter("n3")}
	k := KillLeader(Kill(), func(context.Context) (string, error) { return "n2", nil })
	if got := stopsOf(t, k); got != [3]bool{} {
		t.Fatalf("before the inject: held %v", got)
	}
	if err := k.Inject(ctx, targets); err != nil {
		t.Fatal(err)
	}
	if got := stopsOf(t, k); got != [3]bool{false, true, false} {
		t.Fatalf("after the inject: held %v, want only n2", got)
	}
	if err := k.Heal(ctx); err != nil {
		t.Fatal(err)
	}
	if got := stopsOf(t, k); got != [3]bool{} {
		t.Fatalf("after the heal: held %v", got)
	}
	if _, count := k.(Stopper).Stops("n2"); count != 1 {
		t.Fatalf("n2 was held %d times, want 1", count)
	}
}

func TestKillHoldsANodeUntilItsHealSucceeds(t *testing.T) {
	ctx := context.Background()
	n1, n2 := newRestarter("n1"), newRestarter("n2")
	k := Kill()
	n2.fail("signal", ErrUnsupported)
	if err := k.Inject(ctx, []Target{n1, n2}); err == nil {
		t.Fatal("Inject succeeded on a target that cannot be signalled")
	}
	if got := stopsOf(t, k); got != [3]bool{true, false, false} {
		t.Fatalf("held %v, want n1 and not the untouched n2", got)
	}
	n1.fail("restart", errBoom)
	if err := k.Heal(ctx); err == nil {
		t.Fatal("Heal succeeded with a failing restart")
	}
	if got := stopsOf(t, k); got != [3]bool{true, false, false} {
		t.Fatalf("after a failed heal: held %v, want n1", got)
	}
	n1.fail("restart", nil)
	if err := k.Heal(ctx); err != nil {
		t.Fatal(err)
	}
	if got := stopsOf(t, k); got != [3]bool{} {
		t.Fatalf("after the heal: held %v", got)
	}
}

// TestOnlyStoppingFaultsHoldANode: a pause or a partition leaves the server
// running, so an exit under one is the server's own.
func TestOnlyStoppingFaultsHoldANode(t *testing.T) {
	disk, err := NewDiskFull(DiskFullConfig{Path: "/data"})
	if err != nil {
		t.Fatal(err)
	}
	stopsOf(t, disk)
	stopsOf(t, KillSealed())
	if _, ok := Pause().(Stopper); ok {
		t.Fatal("pause says it can stop a server")
	}
}
