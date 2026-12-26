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
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// placementWatcherStub reports no placement changes until its context ends.
type placementWatcherStub struct{}

func (placementWatcherStub) Watch(ctx context.Context) (<-chan placement.Event, error) {
	ch := make(chan placement.Event)
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch, nil
}

// TestReplicaForwardingOption_ClusteredNodeWithNoLogger: a node built with no
// logger still composes forwarding, its locator on the node's live background
// context. It lives apart from replica_forwarding_test.go, whose raft build
// constraint would drop it from every other tag set.
func TestReplicaForwardingOption_ClusteredNodeWithNoLogger(t *testing.T) {
	client := newBareStandaloneNode(t).featureClient.Load()
	if client == nil {
		t.Fatal("precondition: a started node holds a feature client")
	}
	n := &Node{}
	ctx := n.background()
	t.Cleanup(n.bgCancel)
	opt, err := n.replicaForwardingOption(qrdbconfig.DefaultConfig(), false, placementWatcherStub{}, client)
	if err != nil {
		t.Fatalf("replicaForwardingOption: %v", err)
	}
	if opt == nil {
		t.Fatal("a clustered node with forwarding on must get the forwarding option")
	}
	if ctx.Err() != nil {
		t.Fatal("the locator runs on the node's background context, which must still be live")
	}
}
