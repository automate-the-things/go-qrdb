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

package node

import (
	"context"
	"errors"
	"testing"
)

// TestStartClusterSeal_NothingToMonitor: a node with no cluster-seal holder,
// host or barriers starts nothing and boots on; a boot whose caller already
// gave up gets its cancellation first, so the failure path runs.
func TestStartClusterSeal_NothingToMonitor(t *testing.T) {
	n := &Node{}
	if err := n.startClusterSeal(context.Background(), nil, nil, nil, nil); err != nil {
		t.Fatalf("startClusterSeal: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := n.startClusterSeal(ctx, nil, nil, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("startClusterSeal on a canceled boot = %v; want context.Canceled", err)
	}
}
