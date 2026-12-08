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

//go:build benchmark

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
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/performance/runmodes"
)

var (
	qrdbdBin  = flag.String("qrdbd", "bin/runmodes/qrdbd", "qrdbd binary (built with codec_json raft qrdb_sql qrdb_mysql qrdb_vector)")
	qrdbBin   = flag.String("qrdb", "bin/runmodes/qrdb", "qrdb CLI binary")
	workDir   = flag.String("work", "", "work directory on the disk under test; each invocation runs in a new invocation-* directory beneath it (default: a new temp dir)")
	clientsF  = flag.String("clients", "1,8,64", "comma-separated client counts")
	runs      = flag.Int("runs", 3, "measurement runs per mode")
	ops       = flag.Int("ops", 2000, "operations per workload cell, shared by the clients")
	duration  = flag.Duration("duration", 0, "upper bound of one cell (0 = run all -ops)")
	keys      = flag.Int("keys", 1000, "keys, rows and vectors the read workloads draw from")
	workloadF = flag.String("workloads", "kv,sql,vector", "comma-separated workload families: kv, sql, vector")
	modesF    = flag.String("modes", "standalone,raft", "comma-separated run modes")
	outFile   = flag.String("out", "", "JSON results file (default: <work>/invocation-*/runmodes.json)")
	smoke     = flag.Bool("smoke", false, "smoke run: 1 client, 1 run, a few dozen ops, KV only")
	timeout   = flag.Duration("timeout", 2*time.Hour, "deadline of the whole benchmark")
)

func main() {
	flag.Parse()
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if *smoke {
		*clientsF, *runs, *ops, *keys, *workloadF, *duration = "1", 1, 40, 20, "kv", 0
	}
	clients, err := runmodes.ParseClients(*clientsF)
	if err != nil {
		return err
	}
	ws, err := runmodes.Workloads(strings.Split(*workloadF, ","))
	if err != nil {
		return err
	}
	if *runs < 1 {
		return fmt.Errorf("benchrunmodes: -runs must be at least 1")
	}
	dir := *workDir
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
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	cfg := runmodes.DefaultConfig()
	cfg.Ops, cfg.Duration, cfg.Keys = *ops, *duration, *keys
	withSQL := strings.Contains(*workloadF, "sql")
	modes := strings.Split(*modesF, ",")

	var all []runmodes.Run
	for r := 0; r < *runs; r++ {
		// Alternate the order so neither mode always runs on a warm cache.
		order := modes
		if r%2 == 1 {
			order = reverse(modes)
		}
		for _, mode := range order {
			res, err := oneRun(ctx, strings.TrimSpace(mode), filepath.Join(dir, fmt.Sprintf("run%d-%s", r+1, mode)), withSQL, ws, clients, cfg)
			if err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "run %d %-10s first-boot=%.3fs warm=%.3fs recovery=%.3fs rss=%dMiB disk=%dMiB\n",
				r+1, res.Mode, res.FirstBootS, res.WarmStartS, res.RecoveryS, res.PeakRSS>>20, res.DiskBytes>>20)
			all = append(all, res)
		}
	}

	rep := runmodes.BuildReport(meta(dir, clients, cfg), all)
	out := *outFile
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
	fmt.Fprintln(os.Stderr, "results:", out)
	return rep.WriteMarkdown(os.Stdout)
}

func oneRun(ctx context.Context, mode, dir string, withSQL bool, ws []runmodes.Workload, clients []int, cfg runmodes.Config) (runmodes.Run, error) {
	if err := runmodes.PrepareNodeDir(dir); err != nil {
		return runmodes.Run{}, err
	}
	log, err := createLog(dir)
	if err != nil {
		return runmodes.Run{}, err
	}
	defer func() { _ = log.Close() }()
	d, err := runmodes.StartDaemon(ctx, runmodes.DaemonConfig{Qrdbd: *qrdbdBin, Qrdb: *qrdbBin, Mode: mode, Dir: dir, SQL: withSQL, Log: log})
	if err != nil {
		return runmodes.Run{}, fmt.Errorf("%s (log %s): %w", mode, log.Name(), err)
	}
	defer func() { _ = d.Stop() }()
	res := runmodes.Run{Mode: mode, FirstBootS: d.Startup.Seconds()}
	if res.Cells, err = runmodes.RunWorkloads(ctx, d, ws, clients, cfg); err != nil {
		return res, err
	}
	for _, c := range res.Cells {
		fmt.Fprintf(os.Stderr, "  %-10s %-14s clients=%-3d ops/s=%9.0f p50=%7.2fms p99=%7.2fms\n", mode, c.Workload, c.Clients, c.OpsPerS, c.P50ms, c.P99ms)
	}
	if res.PeakRSS, err = runmodes.PeakRSS(d.PID()); err != nil {
		return res, err
	}
	if res.DiskBytes, err = runmodes.DiskBytes(d.DataDir()); err != nil {
		return res, err
	}
	warm, err := runmodes.MeasureWarmStart(ctx, d)
	if err != nil {
		return res, fmt.Errorf("%s warm restart (log %s): %w", mode, log.Name(), err)
	}
	res.WarmStartS = warm.Seconds()
	rec, err := runmodes.MeasureRecovery(ctx, d, runmodes.RecoveryKeys)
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

func meta(dir string, clients []int, cfg runmodes.Config) map[string]string {
	cs := make([]string, len(clients))
	for i, c := range clients {
		cs[i] = strconv.Itoa(c)
	}
	m := map[string]string{
		"go":         runtime.Version(),
		"nproc":      strconv.Itoa(runtime.NumCPU()),
		"work":       dir,
		"clients":    strings.Join(cs, ","),
		"runs":       strconv.Itoa(*runs),
		"ops":        strconv.Itoa(cfg.Ops),
		"duration":   cfg.Duration.String(),
		"keys":       strconv.Itoa(cfg.Keys),
		"workloads":  *workloadF,
		"backend":    "pebble",
		"durability": "KV writes: client default WriteOption (Sync); same config file and flags in both modes",
	}
	if out, err := exec.Command("git", "rev-parse", "HEAD").Output(); err == nil {
		m["commit"] = strings.TrimSpace(string(out))
	}
	return m
}
