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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/test/performance/runmodes"
)

var errStub = errors.New("stub failure")

// memKV is an in-memory KV client: Put, Get, Exists and Scan on a map.
type memKV struct {
	transport.KVClient
	mu     sync.Mutex
	m      map[string][]byte
	putErr error
}

func newMemKV() *memKV { return &memKV{m: map[string][]byte{}} }

func (k *memKV) Put(_ context.Context, key string, v []byte, _ ...transport.WriteOption) error {
	if k.putErr != nil {
		return k.putErr
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.m[key] = v
	return nil
}

func (k *memKV) Get(_ context.Context, key string, _ ...transport.ReadOption) ([]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.m[key]
	if !ok {
		return nil, errors.New("key not found")
	}
	return v, nil
}

func (k *memKV) Exists(_ context.Context, key string, _ ...transport.ReadOption) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	_, ok := k.m[key]
	return ok, nil
}

func (k *memKV) Scan(_ context.Context, prefix string, _ ...transport.ReadOption) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := map[string][]byte{}
	for key, v := range k.m {
		if strings.HasPrefix(key, prefix) {
			out[key] = v
		}
	}
	return out, nil
}

// stubTarget is a node held in this process: its KV is memKV, its PID is
// the test process, its data directory a real directory.
type stubTarget struct {
	runmodes.Target
	mode       string
	kv         *memKV
	pid        int
	dataDir    string
	killErr    error
	restartErr error
	stopped    int
}

func (s *stubTarget) Mode() string                   { return s.mode }
func (s *stubTarget) PID() int                       { return s.pid }
func (s *stubTarget) DataDir() string                { return s.dataDir }
func (s *stubTarget) KV() transport.KVClient         { return s.kv }
func (s *stubTarget) Stop() error                    { s.stopped++; return nil }
func (s *stubTarget) Kill() error                    { return s.killErr }
func (s *stubTarget) Restart(context.Context) error  { return s.restartErr }
func (s *stubTarget) Vector() transport.VectorClient { return nil }

// stubStart starts a stubTarget in the node directory and records each
// DaemonConfig it was given; tweak adjusts the target before it is returned.
type stubStart struct {
	mu    sync.Mutex
	cfgs  []runmodes.DaemonConfig
	tweak func(*stubTarget)
	err   error
}

func (s *stubStart) start(_ context.Context, cfg runmodes.DaemonConfig) (runmodes.Target, time.Duration, error) {
	s.mu.Lock()
	s.cfgs = append(s.cfgs, cfg)
	s.mu.Unlock()
	if s.err != nil {
		return nil, 0, s.err
	}
	data := filepath.Join(cfg.Dir, "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		return nil, 0, err
	}
	if err := os.WriteFile(filepath.Join(data, "seg"), make([]byte, 4096), 0o600); err != nil {
		return nil, 0, err
	}
	t := &stubTarget{mode: cfg.Mode, kv: newMemKV(), pid: os.Getpid(), dataDir: data}
	if s.tweak != nil {
		s.tweak(t)
	}
	return t, 25 * time.Millisecond, nil
}

// fakeBin writes a file at dir/name with the permission bits perm.
func fakeBin(t *testing.T, dir, name string, perm os.FileMode) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\nexit 1\n"), perm); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	if err := os.Chmod(p, perm); err != nil {
		t.Fatalf("chmod %s: %v", p, err)
	}
	return p
}

// smallArgs are the arguments of a quick KV-only run on executable stubs.
func smallArgs(t *testing.T, extra ...string) []string {
	t.Helper()
	bin := t.TempDir()
	args := []string{
		"-qrdbd", fakeBin(t, bin, "qrdbd", 0o700),
		"-qrdb", fakeBin(t, bin, "qrdb", 0o700),
		"-work", t.TempDir(),
		"-workloads", "kv", "-clients", "1,2", "-ops", "8", "-keys", "10", "-runs", "1",
		"-timeout", "1m",
	}
	return append(args, extra...)
}

func newBench(t *testing.T, s *stubStart) *bench {
	t.Helper()
	ws, err := runmodes.Workloads([]string{"kv"})
	if err != nil {
		t.Fatalf("workloads: %v", err)
	}
	cfg := runmodes.DefaultConfig()
	cfg.Ops, cfg.Keys = 6, 10
	return &bench{o: options{qrdbd: "qrdbd", qrdb: "qrdb"}, start: s.start, ws: ws, clients: []int{1}, cfg: cfg, stderr: io.Discard}
}

// TestOneRunRefusesOccupiedDir: a node directory an earlier invocation
// initialized is refused before any daemon starts or any file is written.
func TestOneRunRefusesOccupiedDir(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "qrdbd.yaml")
	if err := os.WriteFile(marker, []byte("old"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	s := &stubStart{}
	_, err := newBench(t, s).oneRun(context.Background(), runmodes.ModeStandalone, dir)
	var inUse *runmodes.NodeDirInUseError
	if !errors.As(err, &inUse) {
		t.Fatalf("oneRun on an occupied dir: got %v, want *runmodes.NodeDirInUseError", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "qrdbd.log")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oneRun wrote into the occupied dir: %v", err)
	}
	if len(s.cfgs) != 0 {
		t.Fatalf("oneRun started a node in an occupied dir: %+v", s.cfgs)
	}
}

// TestOneRunMeasuresTheNode: every measurement of a run comes from the node
// the start function returned, which is stopped at the end.
func TestOneRunMeasuresTheNode(t *testing.T) {
	var got *stubTarget
	s := &stubStart{tweak: func(st *stubTarget) { got = st }}
	b := newBench(t, s)
	b.withSQL = true
	dir := filepath.Join(t.TempDir(), "node")
	res, err := b.oneRun(context.Background(), runmodes.ModeRaft, dir)
	if err != nil {
		t.Fatalf("oneRun: %v", err)
	}
	if res.Mode != runmodes.ModeRaft || res.FirstBootS != 0.025 {
		t.Fatalf("run = %+v, want mode raft and first boot 0.025s", res)
	}
	if len(res.Cells) != 3 {
		t.Fatalf("cells = %d, want one per KV workload", len(res.Cells))
	}
	if res.PeakRSS <= 0 || res.DiskBytes < 4096 || res.WarmStartS <= 0 || res.RecoveryS <= 0 {
		t.Fatalf("run measurements missing: %+v", res)
	}
	if got.stopped < 2 {
		t.Fatalf("node stopped %d times, want the warm-restart stop and the final stop", got.stopped)
	}
	cfg := s.cfgs[0]
	if cfg.Qrdbd != "qrdbd" || cfg.Qrdb != "qrdb" || cfg.Mode != runmodes.ModeRaft || cfg.Dir != dir || !cfg.SQL || cfg.Log == nil {
		t.Fatalf("daemon config = %+v", cfg)
	}
	if _, err := os.Stat(filepath.Join(dir, "qrdbd.log")); err != nil {
		t.Fatalf("node log: %v", err)
	}
}

// TestOneRunFailures: each failing measurement ends the run with its step.
func TestOneRunFailures(t *testing.T) {
	cases := []struct {
		name  string
		tweak func(*stubTarget)
		want  string
	}{
		{"workloads", func(st *stubTarget) { st.kv.putErr = errStub }, errStub.Error()},
		{"peak rss", func(st *stubTarget) { st.pid = -1 }, ""},
		{"disk bytes", func(st *stubTarget) { st.dataDir = filepath.Join(st.dataDir, "seg", "x") }, "disk footprint"},
		{"warm restart", func(st *stubTarget) { st.restartErr = errStub }, "warm restart (log "},
		{"recovery", func(st *stubTarget) { st.killErr = errStub }, "recovery (log "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &stubStart{tweak: tc.tweak}
			_, err := newBench(t, s).oneRun(context.Background(), runmodes.ModeStandalone, filepath.Join(t.TempDir(), "node"))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("oneRun: got %v, want an error naming %q", err, tc.want)
			}
		})
	}
}

// TestOneRunStartFails: a node that does not start ends the run with the
// mode and the node log's path.
func TestOneRunStartFails(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	_, err := newBench(t, &stubStart{err: errStub}).oneRun(context.Background(), runmodes.ModeStandalone, dir)
	if !errors.Is(err, errStub) || !strings.Contains(err.Error(), filepath.Join(dir, "qrdbd.log")) {
		t.Fatalf("oneRun: got %v, want the start error with the log path", err)
	}
}

// TestOneRunNodeDirUnderAFile: a node directory beneath a regular file is
// refused.
func TestOneRunNodeDirUnderAFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	s := &stubStart{}
	if _, err := newBench(t, s).oneRun(context.Background(), runmodes.ModeStandalone, filepath.Join(file, "node")); err == nil {
		t.Fatal("oneRun under a regular file succeeded")
	}
	if len(s.cfgs) != 0 {
		t.Fatal("oneRun started a node under a regular file")
	}
}

// TestRunWritesReport: a full run on stub nodes writes the JSON results
// and the Markdown table, alternating the mode order per run.
func TestRunWritesReport(t *testing.T) {
	s := &stubStart{}
	out := filepath.Join(t.TempDir(), "res.json")
	var stdout, stderr bytes.Buffer
	if err := run(smallArgs(t, "-runs", "2", "-out", out), &stdout, &stderr, s.start); err != nil {
		t.Fatalf("run: %v\n%s", err, stderr.String())
	}
	var order []string
	for _, c := range s.cfgs {
		order = append(order, c.Mode+"@"+filepath.Base(c.Dir))
	}
	want := "standalone@run1-standalone raft@run1-raft raft@run2-raft standalone@run2-standalone"
	if strings.Join(order, " ") != want {
		t.Fatalf("node order = %v, want %s", order, want)
	}
	b, err := os.ReadFile(out) // #nosec G304 -- the test's own temp file
	if err != nil {
		t.Fatalf("read results: %v", err)
	}
	var rep map[string]any
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatalf("results are not JSON: %v", err)
	}
	if !strings.Contains(stderr.String(), "results: "+out) || !strings.Contains(stderr.String(), "run 2 standalone") {
		t.Fatalf("progress output:\n%s", stderr.String())
	}
	if !strings.Contains(stdout.String(), "|") {
		t.Fatalf("no Markdown table on stdout:\n%s", stdout.String())
	}
}

// TestRunDefaultWorkAndOut: without -work the run goes to a new temp
// directory, and the results land in its invocation directory.
func TestRunDefaultWorkAndOut(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	bin := t.TempDir()
	s := &stubStart{}
	args := []string{"-smoke", "-modes", "standalone", "-qrdbd", fakeBin(t, bin, "qrdbd", 0o700), "-qrdb", filepath.Join(bin, "absent")}
	if err := run(args, io.Discard, io.Discard, s.start); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(s.cfgs) != 1 || s.cfgs[0].SQL {
		t.Fatalf("smoke run started %+v, want one KV-only node", s.cfgs)
	}
	inv := filepath.Dir(s.cfgs[0].Dir)
	if !strings.HasPrefix(inv, tmp) {
		t.Fatalf("invocation dir %s not under TMPDIR %s", inv, tmp)
	}
	if _, err := os.Stat(filepath.Join(inv, "runmodes.json")); err != nil {
		t.Fatalf("default results file: %v", err)
	}
}

// TestParseFlagsRefusals: bad flags are refused before anything runs.
func TestParseFlagsRefusals(t *testing.T) {
	for _, args := range [][]string{
		{"-nosuchflag"},
		{"-runs", "x"},
		{"-runs", "0"},
		{"stray"},
	} {
		if _, err := parseFlags(args, io.Discard); err == nil {
			t.Errorf("parseFlags(%q) succeeded", args)
		}
	}
	if _, err := parseFlags([]string{"-h"}, io.Discard); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("parseFlags(-h) = %v, want flag.ErrHelp", err)
	}
	o, err := parseFlags([]string{"-smoke", "-runs", "5"}, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags(-smoke): %v", err)
	}
	if o.runs != 1 || o.clients != "1" || o.workloads != "kv" || o.ops != 40 || o.keys != 20 {
		t.Fatalf("smoke options = %+v", o)
	}
}

// TestRunRefusals: run refuses bad settings, binaries and work directories
// before any node starts.
func TestRunRefusals(t *testing.T) {
	bin := t.TempDir()
	plain := fakeBin(t, bin, "plain", 0o600)
	file := fakeBin(t, bin, "file", 0o600)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"bad flag", []string{"-runs", "0"}, "-runs"},
		{"bad clients", []string{"-clients", "x"}, ""},
		{"bad workloads", []string{"-workloads", "nosuch"}, ""},
		{"missing qrdbd", []string{"-qrdbd", filepath.Join(bin, "absent")}, "-qrdbd"},
		{"unexecutable qrdbd", []string{"-qrdbd", plain}, "not an executable"},
		{"directory qrdbd", []string{"-qrdbd", bin}, "not an executable"},
		{"missing qrdb for sql", []string{"-workloads", "kv,sql", "-qrdb", filepath.Join(bin, "absent")}, "-qrdb"},
		{"work under a file", []string{"-work", filepath.Join(file, "work")}, ""},
		{"unwritable out", []string{"-out", filepath.Join(bin, "absent", "res.json")}, "res.json"},
		{"full out", []string{"-out", "/dev/full"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &stubStart{}
			err := run(smallArgs(t, tc.args...), io.Discard, io.Discard, s.start)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("run: got %v, want an error naming %q", err, tc.want)
			}
		})
	}
}

// TestRunUnwritableTempDir: without -work, an unusable TMPDIR is refused.
func TestRunUnwritableTempDir(t *testing.T) {
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "absent"))
	args := smallArgs(t)
	for i, a := range args {
		if a == "-work" {
			args = append(args[:i:i], args[i+2:]...)
			break
		}
	}
	if err := run(args, io.Discard, io.Discard, (&stubStart{}).start); err == nil {
		t.Fatal("run with a missing TMPDIR succeeded")
	}
}

// TestRunRealStarterRefusesUnknownMode: the real daemon starter refuses an
// unknown mode before it launches anything, and run reports it.
func TestRunRealStarterRefusesUnknownMode(t *testing.T) {
	err := run(smallArgs(t, "-modes", "bogus"), io.Discard, io.Discard, startDaemon)
	var re *runmodes.Error
	if !errors.As(err, &re) || re.Step != "mode" || !strings.Contains(err.Error(), "bogus (log ") {
		t.Fatalf("run -modes bogus: got %v, want the mode step error", err)
	}
}

func TestReverse(t *testing.T) {
	if got := strings.Join(reverse([]string{"a", "b", "c"}), ","); got != "c,b,a" {
		t.Fatalf("reverse = %s", got)
	}
	if got := reverse(nil); len(got) != 0 {
		t.Fatalf("reverse(nil) = %v", got)
	}
}

// TestCreateLog: the log is created in a new directory, and refused under
// a regular file.
func TestCreateLog(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b")
	f, err := createLog(dir)
	if err != nil {
		t.Fatalf("createLog: %v", err)
	}
	if f.Name() != filepath.Join(dir, "qrdbd.log") {
		t.Fatalf("log name = %s", f.Name())
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := createLog(filepath.Join(file, "x")); err == nil {
		t.Fatal("createLog under a regular file succeeded")
	}
}

func TestMeta(t *testing.T) {
	cfg := runmodes.DefaultConfig()
	cfg.Ops, cfg.Keys, cfg.Duration = 7, 9, time.Second
	m := meta("/w", []int{1, 8}, options{runs: 2, workloads: "kv,sql"}, cfg)
	want := map[string]string{"work": "/w", "clients": "1,8", "runs": "2", "ops": "7", "keys": "9", "duration": "1s", "workloads": "kv,sql", "backend": "pebble"}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("meta[%s] = %q, want %q", k, m[k], v)
		}
	}
	if m["go"] == "" || m["nproc"] == "" || m["durability"] == "" {
		t.Errorf("meta missing go/nproc/durability: %v", m)
	}
}
