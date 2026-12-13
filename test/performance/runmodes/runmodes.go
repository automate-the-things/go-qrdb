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

// Package runmodes benchmarks the two qrdb run modes on the same
// configuration: mode standalone against mode raft with one replica. It
// holds the workloads, the client fan-out, the statistics and the report
// writer behind the small Target interface, so the same workload code runs
// against a qrdbd binary (the benchmark command) and against an in-process
// node (the unit-speed smoke test).
package runmodes

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The two run modes the benchmark compares.
const (
	ModeStandalone = "standalone"
	ModeRaft       = "raft"
)

// Workload names.
const (
	WorkloadKVPut        = "kv-put"
	WorkloadKVGet        = "kv-get"
	WorkloadKVRange      = "kv-range"
	WorkloadSQLInsert    = "sql-insert"
	WorkloadSQLSelect    = "sql-select"
	WorkloadVectorUpsert = "vector-upsert"
	WorkloadVectorSearch = "vector-search"
)

// Target is one running node of one run mode.
type Target interface {
	// Mode is ModeStandalone or ModeRaft.
	Mode() string
	// Address is the client-facing address the data plane answers on.
	Address() string
	// DataDir is the node's data directory.
	DataDir() string
	// PID is the process that holds the node.
	PID() int
	// KV is the node's key-value client.
	KV() transport.KVClient
	// Vector is the node's vector client, nil when the target has none.
	Vector() transport.VectorClient
	// SQL is a MySQL-wire connection pool, nil when the target has none.
	SQL() *sql.DB
	// Stop shuts the node down gracefully.
	Stop() error
	// Kill ends the node without a graceful shutdown.
	Kill() error
	// Restart starts the node again on the same data directory.
	Restart(ctx context.Context) error
}

// Error is a benchmark step that failed.
type Error struct {
	Step string
	Err  error
}

func (e *Error) Error() string { return "runmodes: " + e.Step + ": " + e.Err.Error() }

func (e *Error) Unwrap() error { return e.Err }

// NodeDirInUseError refuses a node directory that already holds files: a
// node initialized there keeps its first-boot admin bound to the old
// certificate, so a fresh CA written over it can no longer authenticate.
type NodeDirInUseError struct {
	Dir string
}

func (e *NodeDirInUseError) Error() string {
	return "runmodes: node directory " + e.Dir + " is not empty"
}

// NewInvocationDir allocates a fresh, empty directory beneath work for one
// benchmark invocation, so repeated invocations on the same -work never
// reuse a node directory an earlier one initialized.
func NewInvocationDir(work string) (string, error) {
	if err := os.MkdirAll(work, 0o700); err != nil {
		return "", &Error{Step: "work dir", Err: err}
	}
	dir, err := os.MkdirTemp(work, "invocation-")
	if err != nil {
		return "", &Error{Step: "invocation dir", Err: err}
	}
	return dir, nil
}

// PrepareNodeDir creates the directory of one node run, refusing with a
// *NodeDirInUseError a directory that exists and is not empty.
func PrepareNodeDir(dir string) error {
	entries, err := os.ReadDir(dir)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return &Error{Step: "node dir", Err: err}
		}
		return nil
	case err != nil:
		return &Error{Step: "node dir", Err: err}
	case len(entries) > 0:
		return &NodeDirInUseError{Dir: dir}
	}
	return nil
}

// Config shapes one measurement cell.
type Config struct {
	// Ops is the operation count per cell, shared by all clients.
	Ops int
	// Duration bounds a cell when positive; the cell ends at Ops or at
	// Duration, whichever comes first.
	Duration time.Duration
	// Keys is the key space the read workloads draw from.
	Keys int
	// RangeWidth is the number of keys one range read covers.
	RangeWidth int
	// VectorDim is the vector dimension.
	VectorDim int
}

// DefaultConfig is the configuration of a full benchmark cell.
func DefaultConfig() Config {
	return Config{Ops: 2000, Keys: 1000, RangeWidth: 10, VectorDim: 32}
}

// Workload is one timed operation kind.
type Workload struct {
	Name string
	// Needs reports whether the target can run the workload.
	Needs func(Target) bool
	// Setup prepares the data the operation reads.
	Setup func(ctx context.Context, t Target, cfg Config) error
	// Op runs operation i of client c.
	Op func(ctx context.Context, t Target, cfg Config, c, i int) error
}

// Workloads returns the workloads of the named families (kv, sql, vector).
func Workloads(families []string) ([]Workload, error) {
	var out []Workload
	for _, f := range families {
		switch strings.TrimSpace(f) {
		case "kv":
			out = append(out, kvWorkloads()...)
		case "sql":
			out = append(out, sqlWorkloads()...)
		case "vector":
			out = append(out, vectorWorkloads()...)
		default:
			return nil, &Error{Step: "workloads", Err: fmt.Errorf("unknown workload family %q (kv, sql, vector)", f)}
		}
	}
	return out, nil
}

func hasKV(t Target) bool     { return t.KV() != nil }
func hasSQL(t Target) bool    { return t.SQL() != nil }
func hasVector(t Target) bool { return t.Vector() != nil }

func readKey(i int) string { return fmt.Sprintf("bench/r/%08d", i) }

func payload(i int) []byte { return []byte(fmt.Sprintf("value-%08d-%s", i, strings.Repeat("x", 100))) }

func fillKeys(ctx context.Context, t Target, cfg Config) error {
	for i := 0; i < cfg.Keys; i++ {
		if err := t.KV().Put(ctx, readKey(i), payload(i)); err != nil {
			return &Error{Step: "fill keys", Err: err}
		}
	}
	return nil
}

func kvWorkloads() []Workload {
	return []Workload{
		{Name: WorkloadKVPut, Needs: hasKV,
			Op: func(ctx context.Context, t Target, _ Config, c, i int) error {
				return t.KV().Put(ctx, fmt.Sprintf("bench/w/%03d/%08d", c, i), payload(i))
			}},
		{Name: WorkloadKVGet, Needs: hasKV, Setup: fillKeys,
			Op: func(ctx context.Context, t Target, cfg Config, c, i int) error {
				_, err := t.KV().Get(ctx, readKey((c*7919+i)%cfg.Keys))
				return err
			}},
		{Name: WorkloadKVRange, Needs: hasKV, Setup: fillKeys,
			Op: func(ctx context.Context, t Target, cfg Config, c, i int) error {
				// Keys are zero-padded, so a prefix of all digits but the
				// last covers ten consecutive keys.
				n := (c*7919 + i) % cfg.Keys
				prefix := readKey(n)
				prefix = prefix[:len(prefix)-int(math.Log10(float64(max(cfg.RangeWidth, 10))))]
				_, err := t.KV().Scan(ctx, prefix)
				return err
			}},
	}
}

func sqlSetup(ctx context.Context, t Target, cfg Config) error {
	db := t.SQL()
	// Both SQL workloads share the table: the create and the fill run
	// only when the table does not answer yet, so the second workload
	// does not refill it.
	var probe int
	exists := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM bench").Scan(&probe) == nil
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS bench (id BIGINT NOT NULL PRIMARY KEY, v BIGINT, s VARCHAR(64))"); err != nil {
		return &Error{Step: "create table", Err: err}
	}
	for i := 0; i < cfg.Keys; i++ {
		if _, err := db.ExecContext(ctx, "REPLACE INTO bench (id, v, s) VALUES (?, ?, ?)", i, i, "row"); err != nil {
			return &Error{Step: "fill table", Err: err}
		}
	}
	return nil
}

// sqlInsertID keeps insert keys of every cell above the fill keys and
// distinct across cells and clients.
var sqlInsertID struct {
	sync.Mutex
	next int64
}

func nextSQLID() int64 {
	sqlInsertID.Lock()
	defer sqlInsertID.Unlock()
	sqlInsertID.next++
	return 1_000_000_000 + sqlInsertID.next
}

func sqlWorkloads() []Workload {
	return []Workload{
		{Name: WorkloadSQLInsert, Needs: hasSQL, Setup: sqlSetup,
			Op: func(ctx context.Context, t Target, _ Config, _, i int) error {
				_, err := t.SQL().ExecContext(ctx, "INSERT INTO bench (id, v, s) VALUES (?, ?, ?)", nextSQLID(), i, "insert")
				return err
			}},
		{Name: WorkloadSQLSelect, Needs: hasSQL, Setup: sqlSetup,
			Op: func(ctx context.Context, t Target, cfg Config, c, i int) error {
				var v int64
				return t.SQL().QueryRowContext(ctx, "SELECT v FROM bench WHERE id = ?", (c*7919+i)%cfg.Keys).Scan(&v)
			}},
	}
}

// VectorNamespace is the namespace the vector workloads use.
const VectorNamespace = "bench"

func vec(i, dim int) []float32 {
	v := make([]float32, dim)
	for j := range v {
		v[j] = float32((i*31+j*17)%97) / 97
	}
	return v
}

func vectorSetup(ctx context.Context, t Target, cfg Config) error {
	vc := t.Vector()
	if _, err := vc.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{Namespace: VectorNamespace}); err != nil {
		if _, err := vc.CreateNamespace(ctx, &transport.CreateNamespaceRequest{
			Namespace: VectorNamespace, Dimension: uint32(cfg.VectorDim), DistanceMetric: "cosine", IndexType: "HNSW",
		}); err != nil {
			return &Error{Step: "create namespace", Err: err}
		}
	}
	for i := 0; i < cfg.Keys; i++ {
		if _, err := vc.UpsertVector(ctx, &transport.UpsertVectorRequest{Namespace: VectorNamespace, ID: uint64(i + 1), Vector: vec(i, cfg.VectorDim)}); err != nil {
			return &Error{Step: "fill vectors", Err: err}
		}
	}
	return nil
}

func vectorWorkloads() []Workload {
	return []Workload{
		{Name: WorkloadVectorUpsert, Needs: hasVector, Setup: vectorSetup,
			Op: func(ctx context.Context, t Target, cfg Config, c, i int) error {
				id := uint64(cfg.Keys + 1 + (c*cfg.Ops+i)%(cfg.Keys*10))
				_, err := t.Vector().UpsertVector(ctx, &transport.UpsertVectorRequest{Namespace: VectorNamespace, ID: id, Vector: vec(int(id), cfg.VectorDim)})
				return err
			}},
		{Name: WorkloadVectorSearch, Needs: hasVector, Setup: vectorSetup,
			Op: func(ctx context.Context, t Target, cfg Config, c, i int) error {
				_, err := t.Vector().SearchSimilar(ctx, &transport.SearchSimilarRequest{Namespace: VectorNamespace, QueryVector: vec(c*7919+i, cfg.VectorDim), K: 10})
				return err
			}},
	}
}

// Cell is one workload at one client count in one run.
type Cell struct {
	Workload string  `json:"workload"`
	Clients  int     `json:"clients"`
	Ops      int     `json:"ops"`
	Seconds  float64 `json:"seconds"`
	OpsPerS  float64 `json:"ops_per_s"`
	P50ms    float64 `json:"p50_ms"`
	P99ms    float64 `json:"p99_ms"`
}

// RunCell runs op from clients goroutines that share exactly cfg.Ops
// operations (client c runs cfg.Ops/clients, plus one when c is below the
// remainder) until they are done or cfg.Duration elapses, and returns
// throughput and latency.
func RunCell(ctx context.Context, t Target, w Workload, clients int, cfg Config) (Cell, error) {
	if clients < 1 {
		clients = 1
	}
	cctx := ctx
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		cctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}
	var (
		mu       sync.Mutex
		all      []time.Duration
		firstErr error
		wg       sync.WaitGroup
	)
	base, rem := cfg.Ops/clients, cfg.Ops%clients
	start := time.Now()
	for c := 0; c < clients; c++ {
		n := base
		if c < rem {
			n++
		}
		if n == 0 {
			continue
		}
		wg.Add(1)
		go func(c, n int) {
			defer wg.Done()
			lat := make([]time.Duration, 0, n)
			for i := 0; i < n && cctx.Err() == nil; i++ {
				t0 := time.Now()
				err := w.Op(cctx, t, cfg, c, i)
				if err != nil {
					if cctx.Err() != nil && ctx.Err() == nil {
						break // the duration bound ended this operation
					}
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
				lat = append(lat, time.Since(t0))
			}
			mu.Lock()
			all = append(all, lat...)
			mu.Unlock()
		}(c, n)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if firstErr != nil {
		return Cell{}, &Error{Step: fmt.Sprintf("%s %s clients=%d", t.Mode(), w.Name, clients), Err: firstErr}
	}
	if len(all) == 0 {
		return Cell{}, &Error{Step: fmt.Sprintf("%s %s clients=%d", t.Mode(), w.Name, clients), Err: errors.New("no operation completed")}
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	return Cell{
		Workload: w.Name, Clients: clients, Ops: len(all), Seconds: elapsed.Seconds(),
		OpsPerS: float64(len(all)) / elapsed.Seconds(),
		P50ms:   ms(percentile(all, 0.50)), P99ms: ms(percentile(all, 0.99)),
	}, nil
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// RunWorkloads runs every workload the target supports at every client
// count once and returns the cells.
func RunWorkloads(ctx context.Context, t Target, ws []Workload, clients []int, cfg Config) ([]Cell, error) {
	var cells []Cell
	for _, w := range ws {
		if w.Needs != nil && !w.Needs(t) {
			continue
		}
		if w.Setup != nil {
			if err := w.Setup(ctx, t, cfg); err != nil {
				return nil, err
			}
		}
		for _, c := range clients {
			cell, err := RunCell(ctx, t, w, c, cfg)
			if err != nil {
				return nil, err
			}
			cells = append(cells, cell)
		}
	}
	return cells, nil
}

// WaitFirstGet polls until a KV read of key answers, bounded by ctx. A
// missing key is an answer when allowMissing is set. It never sleeps: each
// attempt is itself bounded by a short deadline and the loop ends at ctx.
func WaitFirstGet(ctx context.Context, kv func() transport.KVClient, key string, allowMissing bool) error {
	var last error
	for ctx.Err() == nil {
		c := kv()
		if c == nil {
			last = errors.New("no KV client yet")
			if err := waitTick(ctx); err != nil {
				break
			}
			continue
		}
		actx, cancel := context.WithTimeout(ctx, 2*time.Second)
		var err error
		if allowMissing {
			_, err = c.Exists(actx, key)
		} else {
			_, err = c.Get(actx, key)
		}
		cancel()
		if err == nil {
			return nil
		}
		last = err
		if err := waitTick(ctx); err != nil {
			break
		}
	}
	if last == nil {
		last = ctx.Err()
	}
	return &Error{Step: "first get of " + key, Err: last}
}

// waitTick paces a poll loop on a timer channel bounded by ctx.
func waitTick(ctx context.Context) error {
	tm := time.NewTimer(20 * time.Millisecond)
	defer tm.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-tm.C:
		return nil
	}
}

// RecoveryKeys is the number of writes before the kill of a recovery run.
const RecoveryKeys = 500

// MeasureRecovery writes n keys, kills the target, restarts it on the same
// data directory and returns the time from restart to the first successful
// read of the last written key.
// MeasureWarmStart stops t cleanly and times its second boot on the same
// data dir to the first answered read.
func MeasureWarmStart(ctx context.Context, t Target) (time.Duration, error) {
	if err := t.Stop(); err != nil {
		return 0, &Error{Step: "stop", Err: err}
	}
	start := time.Now()
	if err := t.Restart(ctx); err != nil {
		return 0, &Error{Step: "warm restart", Err: err}
	}
	if err := WaitFirstGet(ctx, t.KV, "bench/startup-probe", true); err != nil {
		return 0, err
	}
	return time.Since(start), nil
}

// MeasureRecovery writes n synced keys through t's KV client, kills the
// process with SIGKILL, restarts it on the same data dir and returns the time
// from the restart to the first answered read of the last write.

func MeasureRecovery(ctx context.Context, t Target, n int) (time.Duration, error) {
	last := ""
	for i := 0; i < n; i++ {
		last = fmt.Sprintf("bench/recovery/%08d", i)
		if err := t.KV().Put(ctx, last, payload(i)); err != nil {
			return 0, &Error{Step: "recovery writes", Err: err}
		}
	}
	if err := t.Kill(); err != nil {
		return 0, &Error{Step: "kill", Err: err}
	}
	start := time.Now()
	if err := t.Restart(ctx); err != nil {
		return 0, &Error{Step: "restart", Err: err}
	}
	if err := WaitFirstGet(ctx, t.KV, last, false); err != nil {
		return 0, err
	}
	return time.Since(start), nil
}

// PeakRSS returns VmHWM of pid in bytes from /proc/<pid>/status.
func PeakRSS(pid int) (int64, error) {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status")
	if err != nil {
		return 0, &Error{Step: "read status", Err: err}
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "VmHWM:") {
			continue
		}
		f := strings.Fields(strings.TrimPrefix(line, "VmHWM:"))
		if len(f) == 0 {
			break
		}
		kb, err := strconv.ParseInt(f[0], 10, 64)
		if err != nil {
			return 0, &Error{Step: "parse VmHWM", Err: err}
		}
		return kb * 1024, nil
	}
	return 0, &Error{Step: "read status", Err: errors.New("no VmHWM line")}
}

// DiskBytes returns the bytes of the regular files under dir.
func DiskBytes(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil // a file removed during the walk (compaction)
			}
			return err
		}
		if d.Type().IsRegular() {
			info, err := d.Info()
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					return nil
				}
				return err
			}
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		return 0, &Error{Step: "disk footprint", Err: err}
	}
	return total, nil
}

// Run is one complete measurement run of one mode.
type Run struct {
	Mode  string `json:"mode"`
	Cells []Cell `json:"cells"`
	// FirstBootS runs from process start on an empty data dir, through the
	// first-boot init, to the first answered read.
	FirstBootS float64 `json:"first_boot_s"`
	// WarmStartS runs from the start of a second boot after a clean stop
	// to the first answered read.
	WarmStartS float64 `json:"warm_start_s"`
	RecoveryS  float64 `json:"recovery_s"`
	PeakRSS    int64   `json:"peak_rss_bytes"`
	DiskBytes  int64   `json:"disk_bytes"`
}

// Summary is the spread of one figure over the runs.
type Summary struct {
	Mean float64 `json:"mean"`
	Min  float64 `json:"min"`
	Max  float64 `json:"max"`
	// CV is the coefficient of variation: the sample standard deviation
	// over the mean (0 for a single run).
	CV float64 `json:"cv"`
	N  int     `json:"n"`
}

// Summarize returns mean, min, max and coefficient of variation of xs.
func Summarize(xs []float64) Summary {
	if len(xs) == 0 {
		return Summary{}
	}
	s := Summary{Min: xs[0], Max: xs[0], N: len(xs)}
	sum := 0.0
	for _, x := range xs {
		sum += x
		s.Min = math.Min(s.Min, x)
		s.Max = math.Max(s.Max, x)
	}
	s.Mean = sum / float64(len(xs))
	if len(xs) > 1 && s.Mean != 0 {
		ss := 0.0
		for _, x := range xs {
			ss += (x - s.Mean) * (x - s.Mean)
		}
		s.CV = math.Sqrt(ss/float64(len(xs)-1)) / math.Abs(s.Mean)
	}
	return s
}

// CellSummary is one workload x clients cell of one mode over the runs.
type CellSummary struct {
	Mode     string  `json:"mode"`
	Workload string  `json:"workload"`
	Clients  int     `json:"clients"`
	OpsPerS  Summary `json:"ops_per_s"`
	P50ms    Summary `json:"p50_ms"`
	P99ms    Summary `json:"p99_ms"`
}

// ModeSummary is the per-process figures of one mode over the runs.
type ModeSummary struct {
	Mode       string  `json:"mode"`
	FirstBootS Summary `json:"first_boot_s"`
	WarmStartS Summary `json:"warm_start_s"`
	RecoveryS  Summary `json:"recovery_s"`
	PeakRSSMB  Summary `json:"peak_rss_mib"`
	DiskMB     Summary `json:"disk_mib"`
}

// Report is the benchmark result.
type Report struct {
	Meta  map[string]string `json:"meta"`
	Runs  []Run             `json:"runs"`
	Cells []CellSummary     `json:"cells"`
	Modes []ModeSummary     `json:"modes"`
}

// BuildReport summarizes runs into cells and per-mode figures.
func BuildReport(meta map[string]string, runs []Run) *Report {
	r := &Report{Meta: meta, Runs: runs}
	type key struct {
		mode, workload string
		clients        int
	}
	var order []key
	vals := map[key][3][]float64{}
	var modes []string
	per := map[string][5][]float64{}
	for _, run := range runs {
		if _, ok := per[run.Mode]; !ok {
			modes = append(modes, run.Mode)
		}
		p := per[run.Mode]
		p[0] = append(p[0], run.FirstBootS)
		p[1] = append(p[1], run.RecoveryS)
		p[2] = append(p[2], float64(run.PeakRSS)/(1<<20))
		p[3] = append(p[3], float64(run.DiskBytes)/(1<<20))
		p[4] = append(p[4], run.WarmStartS)
		per[run.Mode] = p
		for _, c := range run.Cells {
			k := key{run.Mode, c.Workload, c.Clients}
			v, ok := vals[k]
			if !ok {
				order = append(order, k)
			}
			v[0] = append(v[0], c.OpsPerS)
			v[1] = append(v[1], c.P50ms)
			v[2] = append(v[2], c.P99ms)
			vals[k] = v
		}
	}
	for _, k := range order {
		v := vals[k]
		r.Cells = append(r.Cells, CellSummary{Mode: k.mode, Workload: k.workload, Clients: k.clients,
			OpsPerS: Summarize(v[0]), P50ms: Summarize(v[1]), P99ms: Summarize(v[2])})
	}
	for _, m := range modes {
		p := per[m]
		r.Modes = append(r.Modes, ModeSummary{Mode: m, FirstBootS: Summarize(p[0]), WarmStartS: Summarize(p[4]), RecoveryS: Summarize(p[1]),
			PeakRSSMB: Summarize(p[2]), DiskMB: Summarize(p[3])})
	}
	return r
}

// WriteJSON writes the report as indented JSON.
func (r *Report) WriteJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

func fmtSummary(s Summary, prec int) string {
	return fmt.Sprintf("%.*f (%.*f-%.*f, cv %.1f%%)", prec, s.Mean, prec, s.Min, prec, s.Max, s.CV*100)
}

// WriteMarkdown writes the report as Markdown tables: mean (min-max, cv).
func (r *Report) WriteMarkdown(w io.Writer) error {
	var b strings.Builder
	b.WriteString("| workload | clients | mode | ops/s | p50 ms | p99 ms |\n")
	b.WriteString("|---|---:|---|---:|---:|---:|\n")
	cells := append([]CellSummary(nil), r.Cells...)
	sort.SliceStable(cells, func(i, j int) bool {
		if cells[i].Workload != cells[j].Workload {
			return workloadRank(cells[i].Workload) < workloadRank(cells[j].Workload)
		}
		if cells[i].Clients != cells[j].Clients {
			return cells[i].Clients < cells[j].Clients
		}
		return cells[i].Mode > cells[j].Mode // standalone before raft
	})
	for _, c := range cells {
		fmt.Fprintf(&b, "| %s | %d | %s | %s | %s | %s |\n", c.Workload, c.Clients, c.Mode,
			fmtSummary(c.OpsPerS, 0), fmtSummary(c.P50ms, 2), fmtSummary(c.P99ms, 2))
	}
	b.WriteString("\n| mode | first boot s | warm restart s | crash recovery s | peak RSS MiB | disk MiB |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|\n")
	for _, m := range r.Modes {
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s |\n", m.Mode, fmtSummary(m.FirstBootS, 3),
			fmtSummary(m.WarmStartS, 3), fmtSummary(m.RecoveryS, 3), fmtSummary(m.PeakRSSMB, 1), fmtSummary(m.DiskMB, 1))
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func workloadRank(name string) int {
	for i, n := range []string{WorkloadKVPut, WorkloadKVGet, WorkloadKVRange, WorkloadSQLInsert, WorkloadSQLSelect, WorkloadVectorUpsert, WorkloadVectorSearch} {
		if n == name {
			return i
		}
	}
	return 99
}

// ParseClients parses a comma-separated client-count list such as 1,8,64.
func ParseClients(s string) ([]int, error) {
	var out []int
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n < 1 {
			return nil, &Error{Step: "clients", Err: fmt.Errorf("bad client count %q", f)}
		}
		out = append(out, n)
	}
	return out, nil
}
