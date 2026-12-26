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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// TestNode_AnonymousClaimsAreThrottled: the node installs the holder-act
// throttle on its embedded transport, so an in-process caller with no
// identity cannot probe holder usernames without limit. The anonymous policy
// admits a burst of 20 per barrier; the claims below are refused by the
// service (no holder is enrolled), and past the burst by the throttle.
func TestNode_AnonymousClaimsAreThrottled(t *testing.T) {
	ctx := context.Background()
	n := newSharedTenantNode(ctx, t)
	var limited *embedded.HolderActRateLimitedError
	for i := 0; i < 40; i++ {
		_, err := n.Client().Barrier().ShareClaimBegin(ctx, &transport.ShareClaimBeginRequest{Username: "nobody"})
		if errors.As(err, &limited) {
			if i < 20 {
				t.Fatalf("claim %d throttled inside the anonymous burst of 20", i)
			}
			return
		}
	}
	t.Fatal("40 anonymous claims were never throttled")
}

// TestNewHolderActLimit_NodesDoNotShareABucket: two nodes' throttles are
// independent although they share the process-wide engine
// (lifecycle.QuorumLimit).
func TestNewHolderActLimit_NodesDoNotShareABucket(t *testing.T) {
	a, err := newHolderActLimit(nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := newHolderActLimit(nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		a("scope", true)
	}
	if ok, _ := b("scope", true); !ok {
		t.Fatal("exhausting one node's bucket throttled another node")
	}
}
