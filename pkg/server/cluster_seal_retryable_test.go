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

package server

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestClusterSealRetryable: the errors of a system shard electing, as the
// system store reports them, are transient; everything else is final.
func TestClusterSealRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		// The #654 failure, verbatim: a linearizable read timing out.
		{"read timeout", &service.ReadError{Err: quicraft.ErrTimeout}, true},
		{"proposal dropped", quicraft.ErrDropped, true},
		{"aborted by a leadership change", quicraft.ErrAborted, true},
		{"busy", quicraft.ErrBusy, true},
		{"raft not leader", quicraft.ErrNotLeader, true},
		{"shard not ready", quicraft.ErrShardNotReady, true},
		{"read index not ready", &service.ReadError{Err: quicraft.ErrReadIndexNotReady}, true},
		{"no leader known", &service.NotLeaderError{}, true},
		{"leader moved", &service.NotLeaderError{LeaderID: 3}, true},
		{"leader moved past the transport", &transport.NotLeaderError{LeaderID: 3}, true},
		{"nil", nil, false},
		{"sealed", seal.ErrSealed, false},
		{"epoch conflict", &clusterseal.SealEpochConflictError{Barrier: clusterseal.TenantBarrier("rt1")}, false},
		{"cancelled", context.Canceled, false},
		{"raft cancelled", quicraft.ErrCanceled, false},
		{"host closed", quicraft.ErrClosed, false},
		{"shard not found", quicraft.ErrShardNotFound, false},
		{"anything else", errors.New("permission denied"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClusterSealRetryable(tc.err); got != tc.want {
				t.Fatalf("ClusterSealRetryable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
