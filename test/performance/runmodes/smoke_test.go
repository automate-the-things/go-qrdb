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

package runmodes

import (
	"context"
	"database/sql"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// inProcess is an in-process node of one run mode: NewStandaloneNode, or
// NewClusteredNode with a single member (quicraft without a transport).
type inProcess struct {
	t    *testing.T
	mode string
	cfg  *qrdbconfig.Config
	addr string
	n    *node.Node
}

var _ Target = (*inProcess)(nil)

func newInProcess(t *testing.T, mode string) *inProcess {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	// The smoke proves the workload code runs in each mode, not
	// authorization; the embedded transport's own tests cover auth.
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	p := &inProcess{t: t, mode: mode, cfg: cfg}
	if mode == ModeRaft {
		port, err := qrdbdharness.ReserveUDPPort()
		if err != nil {
			t.Fatalf("raft port: %v", err)
		}
		p.addr = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	}
	if err := p.Restart(context.Background()); err != nil {
		t.Fatalf("start %s: %v", mode, err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	return p
}

func (p *inProcess) Mode() string                   { return p.mode }
func (p *inProcess) Address() string                { return p.addr }
func (p *inProcess) DataDir() string                { return p.cfg.Raft.DataDir }
func (p *inProcess) PID() int                       { return os.Getpid() }
func (p *inProcess) Vector() transport.VectorClient { return nil }
func (p *inProcess) SQL() *sql.DB                   { return nil }
func (p *inProcess) Kill() error                    { return p.Stop() }

func (p *inProcess) KV() transport.KVClient {
	if p.n == nil {
		return nil
	}
	return p.n.Client().KV()
}

func (p *inProcess) Stop() error {
	if p.n == nil {
		return nil
	}
	err := p.n.Close()
	p.n = nil
	return err
}

func (p *inProcess) Restart(ctx context.Context) error {
	var err error
	if p.mode == ModeRaft {
		p.n, err = node.NewClusteredNode(ctx, p.cfg, map[uint64]string{1: p.addr}, nil)
	} else {
		p.n, err = node.NewStandaloneNode(ctx, p.cfg, nil)
	}
	return err
}

// TestSmokeBothModes runs the KV workloads of the benchmark at smoke scale
// against an in-process node of each mode.
func TestSmokeBothModes(t *testing.T) {
	ws, err := Workloads([]string{"kv"})
	if err != nil {
		t.Fatalf("Workloads: %v", err)
	}
	cfg := Config{Ops: 12, Keys: 10, RangeWidth: 5, VectorDim: 4}
	for _, mode := range []string{ModeStandalone, ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			target := newInProcess(t, mode)
			if err := WaitFirstGet(ctx, target.KV, "bench/startup-probe", true); err != nil {
				t.Fatalf("first get: %v", err)
			}
			cells, err := RunWorkloads(ctx, target, ws, []int{1}, cfg)
			if err != nil {
				t.Fatalf("RunWorkloads: %v", err)
			}
			if len(cells) != len(ws) {
				t.Fatalf("got %d cells, want %d", len(cells), len(ws))
			}
			for _, c := range cells {
				if c.Ops <= 0 || c.OpsPerS <= 0 {
					t.Fatalf("%s: empty cell %+v", c.Workload, c)
				}
			}
			rep := BuildReport(nil, []Run{{Mode: mode, Cells: cells}})
			if len(rep.Cells) != len(cells) || len(rep.Modes) != 1 {
				t.Fatalf("report: %d cells, %d modes", len(rep.Cells), len(rep.Modes))
			}
		})
	}
}

func TestSummarize(t *testing.T) {
	s := Summarize([]float64{1, 2, 3})
	if s.Mean != 2 || s.Min != 1 || s.Max != 3 || s.N != 3 {
		t.Fatalf("Summarize = %+v", s)
	}
	if s.CV < 0.49 || s.CV > 0.51 { // sample stddev 1 over mean 2
		t.Fatalf("CV = %v, want 0.5", s.CV)
	}
	if got := Summarize([]float64{5}); got.CV != 0 || got.Mean != 5 {
		t.Fatalf("single run = %+v", got)
	}
	if got := Summarize(nil); got != (Summary{}) {
		t.Fatalf("no runs = %+v, want the zero summary", got)
	}
}
