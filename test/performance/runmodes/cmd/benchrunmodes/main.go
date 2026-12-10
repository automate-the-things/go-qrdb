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

// Command benchrunmodes benchmarks mode standalone against mode raft with
// one replica (docs/run-modes/benchmark.md): the same qrdbd binary, the
// same flags but --mode and the raft-only flags, the same disk. Each run
// starts a fresh node per mode and times its first boot (through the
// first-boot init) to the first answered read, runs every workload at every
// client count, reads peak RSS and the disk footprint, times a warm restart
// after a clean stop, then kills the node and times crash recovery. It writes JSON and a
// Markdown table. Run it with make bench-run-modes.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/performance/runmodes"
)

// options are the command's flags.
type options struct {
	qrdbd, qrdb, work, clients, workloads, modes, out string
	runs, ops, keys                                   int
	duration, timeout                                 time.Duration
	smoke                                             bool
}

// startFunc starts one node and returns it with the time its first boot
// took to answer the first read.
type startFunc func(ctx context.Context, cfg runmodes.DaemonConfig) (runmodes.Target, time.Duration, error)

// bench is one invocation's parsed settings.
type bench struct {
	o       options
	start   startFunc
	ws      []runmodes.Workload
	clients []int
	cfg     runmodes.Config
	withSQL bool
	stderr  io.Writer
}

func main() {
	err := run(os.Args[1:], os.Stdout, os.Stderr, startDaemon)
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// startDaemon starts a real qrdbd.
func startDaemon(ctx context.Context, cfg runmodes.DaemonConfig) (runmodes.Target, time.Duration, error) {
	d, err := runmodes.StartDaemon(ctx, cfg)
	if err != nil {
		return nil, 0, err
	}
	return d, d.Startup, nil
}

// parseFlags parses the command line; usage and parse errors go to stderr.
func parseFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("benchrunmodes", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.qrdbd, "qrdbd", "bin/runmodes/qrdbd", "qrdbd binary (built with codec_json raft qrdb_sql qrdb_mysql qrdb_vector)")
	fs.StringVar(&o.qrdb, "qrdb", "bin/runmodes/qrdb", "qrdb CLI binary (needed by the sql workloads)")
	fs.StringVar(&o.work, "work", "", "work directory on the disk under test; each invocation runs in a new invocation-* directory beneath it (default: a new temp dir)")
	fs.StringVar(&o.clients, "clients", "1,8,64", "comma-separated client counts")
	fs.IntVar(&o.runs, "runs", 3, "measurement runs per mode")
	fs.IntVar(&o.ops, "ops", 2000, "operations per workload cell, shared by the clients")
	fs.DurationVar(&o.duration, "duration", 0, "upper bound of one cell (0 = run all -ops)")
	fs.IntVar(&o.keys, "keys", 1000, "keys, rows and vectors the read workloads draw from")
	fs.StringVar(&o.workloads, "workloads", "kv,sql,vector", "comma-separated workload families: kv, sql, vector")
	fs.StringVar(&o.modes, "modes", "standalone,raft", "comma-separated run modes")
	fs.StringVar(&o.out, "out", "", "JSON results file (default: <work>/invocation-*/runmodes.json)")
	fs.BoolVar(&o.smoke, "smoke", false, "smoke run: 1 client, 1 run, a few dozen ops, KV only")
	fs.DurationVar(&o.timeout, "timeout", 2*time.Hour, "deadline of the whole benchmark")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("benchrunmodes: unexpected arguments %q", fs.Args())
	}
	if o.smoke {
		o.clients, o.runs, o.ops, o.keys, o.workloads, o.duration = "1", 1, 40, 20, "kv", 0
	}
	if o.runs < 1 {
		return o, fmt.Errorf("benchrunmodes: -runs must be at least 1")
	}
	return o, nil
}

// checkExecutable refuses a binary flag that names no executable file.
func checkExecutable(flagName, path string) error {
	st, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("benchrunmodes: %s: %w", flagName, err)
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("benchrunmodes: %s %s is not an executable file", flagName, path)
	}
	return nil
}

// run runs the benchmark the arguments describe, starting each node with
// start; the Markdown table goes to stdout, progress to stderr.
func run(args []string, stdout, stderr io.Writer, start startFunc) error {
	o, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	b := &bench{o: o, start: start, stderr: stderr, withSQL: strings.Contains(o.workloads, "sql")}
	if b.clients, err = runmodes.ParseClients(o.clients); err != nil {
		return err
	}
	if b.ws, err = runmodes.Workloads(strings.Split(o.workloads, ",")); err != nil {
		return err
	}
	if err := checkExecutable("-qrdbd", o.qrdbd); err != nil {
		return err
	}
	if b.withSQL {
		if err := checkExecutable("-qrdb", o.qrdb); err != nil {
			return err
		}
	}
	dir := o.work
	if dir == "" {
		if dir, err = os.MkdirTemp("", "runmodes-"); err != nil {
			return err
		}
	}
	if dir, err = filepath.Abs(dir); err != nil {
		return err
	}
	// Every invocation gets its own directory beneath -work: a node
	// directory an earlier invocation initialized is never reused.
	if dir, err = runmodes.NewInvocationDir(dir); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
	defer cancel()

	b.cfg = runmodes.DefaultConfig()
	b.cfg.Ops, b.cfg.Duration, b.cfg.Keys = o.ops, o.duration, o.keys
	modes := strings.Split(o.modes, ",")

	var all []runmodes.Run
	for r := 0; r < o.runs; r++ {
		// Alternate the order so neither mode always runs on a warm cache.
		order := modes
		if r%2 == 1 {
			order = reverse(modes)
		}
		for _, mode := range order {
			mode = strings.TrimSpace(mode)
			res, err := b.oneRun(ctx, mode, filepath.Join(dir, fmt.Sprintf("run%d-%s", r+1, mode)))
			if err != nil {
				return err
			}
			fmt.Fprintf(stderr, "run %d %-10s first-boot=%.3fs warm=%.3fs recovery=%.3fs rss=%dMiB disk=%dMiB\n",
				r+1, res.Mode, res.FirstBootS, res.WarmStartS, res.RecoveryS, res.PeakRSS>>20, res.DiskBytes>>20)
			all = append(all, res)
		}
	}

	rep := runmodes.BuildReport(meta(dir, b.clients, o, b.cfg), all)
	out := o.out
	if out == "" {
		out = filepath.Join(dir, "runmodes.json")
	}
	f, err := os.Create(out) // #nosec G304 -- the operator's own -out flag
	if err != nil {
		return err
	}
	if err := rep.WriteJSON(f); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	fmt.Fprintln(stderr, "results:", out)
	return rep.WriteMarkdown(stdout)
}

// oneRun starts a fresh node of the mode in dir and measures it.
func (b *bench) oneRun(ctx context.Context, mode, dir string) (runmodes.Run, error) {
	if err := runmodes.PrepareNodeDir(dir); err != nil {
		return runmodes.Run{}, err
	}
	log, err := createLog(dir)
	if err != nil {
		return runmodes.Run{}, err
	}
	defer func() { _ = log.Close() }()
	t, startup, err := b.start(ctx, runmodes.DaemonConfig{Qrdbd: b.o.qrdbd, Qrdb: b.o.qrdb, Mode: mode, Dir: dir, SQL: b.withSQL, Log: log})
	if err != nil {
		return runmodes.Run{}, fmt.Errorf("%s (log %s): %w", mode, log.Name(), err)
	}
	defer func() { _ = t.Stop() }()
	res := runmodes.Run{Mode: mode, FirstBootS: startup.Seconds()}
	if res.Cells, err = runmodes.RunWorkloads(ctx, t, b.ws, b.clients, b.cfg); err != nil {
		return res, err
	}
	for _, c := range res.Cells {
		fmt.Fprintf(b.stderr, "  %-10s %-14s clients=%-3d ops/s=%9.0f p50=%7.2fms p99=%7.2fms\n", mode, c.Workload, c.Clients, c.OpsPerS, c.P50ms, c.P99ms)
	}
	if res.PeakRSS, err = runmodes.PeakRSS(t.PID()); err != nil {
		return res, err
	}
	if res.DiskBytes, err = runmodes.DiskBytes(t.DataDir()); err != nil {
		return res, err
	}
	warm, err := runmodes.MeasureWarmStart(ctx, t)
	if err != nil {
		return res, fmt.Errorf("%s warm restart (log %s): %w", mode, log.Name(), err)
	}
	res.WarmStartS = warm.Seconds()
	rec, err := runmodes.MeasureRecovery(ctx, t, runmodes.RecoveryKeys)
	if err != nil {
		return res, fmt.Errorf("%s recovery (log %s): %w", mode, log.Name(), err)
	}
	res.RecoveryS = rec.Seconds()
	return res, nil
}

func createLog(dir string) (*os.File, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return os.Create(filepath.Join(dir, "qrdbd.log")) // #nosec G304 -- under the operator's work dir
}

func reverse(s []string) []string {
	out := make([]string, len(s))
	for i, v := range s {
		out[len(s)-1-i] = v
	}
	return out
}

func meta(dir string, clients []int, o options, cfg runmodes.Config) map[string]string {
	cs := make([]string, len(clients))
	for i, c := range clients {
		cs[i] = strconv.Itoa(c)
	}
	m := map[string]string{
		"go":         runtime.Version(),
		"nproc":      strconv.Itoa(runtime.NumCPU()),
		"work":       dir,
		"clients":    strings.Join(cs, ","),
		"runs":       strconv.Itoa(o.runs),
		"ops":        strconv.Itoa(cfg.Ops),
		"duration":   cfg.Duration.String(),
		"keys":       strconv.Itoa(cfg.Keys),
		"workloads":  o.workloads,
		"backend":    "pebble",
		"durability": "KV writes: client default WriteOption (Sync); same config file and flags in both modes",
	}
	if out, err := exec.Command("git", "rev-parse", "HEAD").Output(); err == nil {
		m["commit"] = strings.TrimSpace(string(out))
	}
	return m
}
