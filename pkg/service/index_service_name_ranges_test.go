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

package service

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// nameRangesGatedHost is a FeatureGatedHost that answers index-name-ranges
// as active or not, and every other feature as active.
type nameRangesGatedHost struct {
	*catalogGatedHost
}

func (h nameRangesGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.IndexNameRanges || h.active
}

// A create beside an index whose key range it shares is refused only once
// every member refuses it alike (go-qrdb#2753): on a gated host the create
// is proposed with NameRanges set exactly when index-name-ranges is active,
// and on a host that gates nothing always.
func TestIndexService_CreateIndex_NameRangesFollowsTheGate(t *testing.T) {
	for _, active := range []bool{false, true} {
		host := nameRangesGatedHost{newCatalogGatedHost(t, active)}
		if err := NewIndexService(host, 1).CreateIndex(context.Background(), "a:b", "f", IndexConfig{}); err != nil {
			t.Fatalf("CreateIndex (gate %v): %v", active, err)
		}
		if len(host.creates) != 1 || host.creates[0].NameRanges != active {
			t.Fatalf("gate %v: proposed creates %+v, want one with NameRanges=%v", active, host.creates, active)
		}
	}

	var proposed []byte
	ungated := &mockHost{syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		proposed = cmd
		return sm.Result{Value: 1}, nil
	}}
	if err := NewIndexService(ungated, 1).CreateIndex(context.Background(), "a:b", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex on an ungated host: %v", err)
	}
	if _, _, opts, err := protocol.DecodeIndexCreateOpts(proposed[1:]); err != nil || !opts.NameRanges {
		t.Fatalf("ungated create = %+v (%v), want NameRanges set", opts, err)
	}
}
