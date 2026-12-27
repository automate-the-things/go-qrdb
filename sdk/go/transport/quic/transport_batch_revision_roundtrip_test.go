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

package quic

import (
	"context"
	"testing"
	"time"

	quicserver "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/mvcchost"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestQUICRoundTrip_ExecuteBatch_RevisionFromRealEngine drives a batch through
// the QUIC server into a real MVCC engine and checks that the revision the
// engine assigned reaches the client unchanged.
func TestQUICRoundTrip_ExecuteBatch_RevisionFromRealEngine(t *testing.T) {
	host := mvcchost.New(t)
	serverCfg, clientCfg := e2eTLS(t)
	srv := quicserver.NewServer(host.KV(), roundTripAdmin{}, "127.0.0.1:0",
		quicserver.WithTLS(serverCfg),
		quicserver.WithMVCC(host.MVCC()),
		quicserver.WithBatch(host.Batch()),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	tr, err := New(transport.WithAddress(srv.Addr()), transport.WithTLSConfig(clientCfg), transport.WithTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tr.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	mvcchost.CheckBatchRevision(t, tr, "quic-")
}
