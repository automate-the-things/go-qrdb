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
package backend_test

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ledgerProbeSM is a state machine that, at every apply, reads which
// features the ledger under dir records: a write applied before its
// feature is recorded shows up as an apply with the feature missing.
type ledgerProbeSM struct {
	dir string

	mu      sync.Mutex
	applies [][]feature.Feature
}

func (p *ledgerProbeSM) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	recorded, err := featuregate.ReadLedger(p.dir)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.applies = append(p.applies, recorded)
	p.mu.Unlock()
	for i := range entries {
		results[i] = sm.Result{}
	}
	return nil
}

func (p *ledgerProbeSM) Lookup(context.Context, interface{}) (interface{}, error) {
	return nil, nil
}

func (p *ledgerProbeSM) Close(context.Context) error { return nil }

func (p *ledgerProbeSM) seen() [][]feature.Feature {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.applies)
}

// A LocalBackend over a fresh data directory records no data feature until
// that feature writes, and records it before the write is applied, so
// before it is acknowledged. A record that fails refuses the write.
func TestLocalBackend_RecordsDataFeatureOnFirstWrite(t *testing.T) {
	f := featuregate.TimeSeriesData
	write := func(lb *backend.LocalBackend) error {
		ts := service.NewTimeSeriesService(lb, 1)
		return ts.Write(context.Background(), "cpu", 1, time.Unix(1, 0), nil)
	}

	t.Run("records before the write", func(t *testing.T) {
		dir := t.TempDir()
		probe := &ledgerProbeSM{dir: dir}
		lb := backend.NewLocalBackendWithLedger(probe, dir)
		t.Cleanup(func() { _ = lb.Close() })

		recorded, err := featuregate.ReadLedger(dir)
		if err != nil || len(recorded) != 0 {
			t.Fatalf("fresh directory: recorded %v, err %v; want none", recorded, err)
		}
		// Its one group is this process, so it gates no feature; a service
		// that asks a host which features are on must read it as such.
		if _, gated := any(lb).(service.FeatureGatedHost); gated {
			t.Fatal("LocalBackend is a FeatureGatedHost; a single process gates nothing")
		}
		// A write the service cannot encode never reaches the host, so it
		// leaves no record either.
		if err := service.NewTimeSeriesService(lb, 1).Write(context.Background(), strings.Repeat("m", math.MaxUint16+1), 1, time.Unix(1, 0), nil); err == nil {
			t.Fatal("a metric name past the wire limit was encoded")
		}
		if recorded, _ = featuregate.ReadLedger(dir); len(recorded) != 0 {
			t.Fatalf("a write that was never proposed recorded %v", recorded)
		}

		err = write(lb)
		if !slices.Contains(featuregate.Supported(), f) {
			var unsupported *featuregate.UnsupportedFeatureError
			if !errors.As(err, &unsupported) {
				t.Fatalf("binary without %s: write err %v; want *UnsupportedFeatureError", f, err)
			}
			if len(probe.seen()) != 0 {
				t.Fatalf("refused write was applied")
			}
			return
		}
		if err != nil {
			t.Fatalf("write: %v", err)
		}
		applies := probe.seen()
		if len(applies) != 1 || !slices.Contains(applies[0], f) {
			t.Fatalf("applies saw ledgers %v; want one apply with %s already recorded", applies, f)
		}
		recorded, err = featuregate.ReadLedger(dir)
		if err != nil || !slices.Equal(recorded, []feature.Feature{f}) {
			t.Fatalf("after write: recorded %v, err %v; want only %s", recorded, err, f)
		}
	})

	t.Run("a failed record refuses the write", func(t *testing.T) {
		parent := t.TempDir()
		dir := filepath.Join(parent, "not-a-dir")
		if err := os.WriteFile(dir, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		probe := &ledgerProbeSM{dir: parent}
		lb := backend.NewLocalBackendWithLedger(probe, dir)
		t.Cleanup(func() { _ = lb.Close() })

		// A binary without the feature refuses before it reaches the file.
		var ledgerErr *featuregate.LedgerError
		var unsupported *featuregate.UnsupportedFeatureError
		if err := write(lb); !errors.As(err, &ledgerErr) && !errors.As(err, &unsupported) {
			t.Fatalf("write err %v; want *featuregate.LedgerError", err)
		}
		if n := len(probe.seen()); n != 0 {
			t.Fatalf("%d applies; a write whose feature was not recorded must not apply", n)
		}
	})

	t.Run("no ledger directory records nothing", func(t *testing.T) {
		probe := &ledgerProbeSM{dir: t.TempDir()}
		lb := backend.NewLocalBackend(probe)
		t.Cleanup(func() { _ = lb.Close() })
		if err := lb.RecordDataFeature(1, f); err != nil {
			t.Fatalf("RecordDataFeature without a ledger: %v", err)
		}
	})
}
