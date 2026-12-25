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
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// boundsGatedHost is a clustered host on which every feature but
// timeSeriesMetricBounds is active, and that one as active says: a group with
// a member that ignores the marker.
type boundsGatedHost struct {
	*mockHost
	active bool
}

func (h *boundsGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != timeSeriesMetricBounds || h.active
}

var _ FeatureGatedHost = (*boundsGatedHost)(nil)

// The proposer asks for the feature by a name of its own; were it not the
// name the gate advertises, the marker would never be proposed.
func TestTimeSeriesMetricBounds_IsAdvertised(t *testing.T) {
	if !slices.Contains(featuregate.Supported(), timeSeriesMetricBounds) {
		t.Fatalf("featuregate.Supported() lacks %q", timeSeriesMetricBounds)
	}
}

func TestTimeSeriesService_MetricBoundsMarkerFollowsTheGate(t *testing.T) {
	var proposed []byte
	inner := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			proposed = bytes.Clone(cmd)
			return sm.Result{Value: 1}, nil
		},
	}
	cutoff := time.Unix(0, 1700000000000000000)
	encode := func(cmd []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return cmd
	}
	for _, tc := range []struct {
		name   string
		host   Host
		marked bool
	}{
		{name: "not active", host: &boundsGatedHost{mockHost: inner}, marked: false},
		{name: "active", host: &boundsGatedHost{mockHost: inner, active: true}, marked: true},
		{name: "host that gates nothing", host: inner, marked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := NewTimeSeriesService(tc.host, 1)

			if err := svc.DeleteSeries(context.Background(), &DeleteRequest{Metric: "disk"}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			if want := encode(protocol.EncodeTSDeleteSeries("disk", 0, 0, nil, tc.marked)); !bytes.Equal(proposed, want) {
				t.Fatalf("DeleteSeries proposed %x, want %x", proposed, want)
			}

			if err := svc.ApplyRetention(context.Background(), "disk", cutoff); err != nil {
				t.Fatalf("ApplyRetention: %v", err)
			}
			if want := encode(protocol.EncodeTSApplyRetention("disk", cutoff.UnixNano(), tc.marked)); !bytes.Equal(proposed, want) {
				t.Fatalf("ApplyRetention proposed %x, want %x", proposed, want)
			}
		})
	}
}
