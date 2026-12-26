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

package rest

import (
	"testing"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/mvcchost"
)

// TestRESTRoundTrip_ExecuteBatch_RevisionFromRealEngine drives a batch through
// the REST server into a real MVCC engine and checks that the revision the
// engine assigned reaches the client unchanged.
func TestRESTRoundTrip_ExecuteBatch_RevisionFromRealEngine(t *testing.T) {
	host := mvcchost.New(t)
	serverTLS, roots := generateRoundTripTLSConfig(t)
	srv := restserver.NewServer(host.KV(), roundTripAdminStub{}, "127.0.0.1:0",
		restserver.WithMVCC(host.MVCC()),
		restserver.WithBatch(host.Batch()),
		restserver.WithTLS(serverTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	mvcchost.CheckBatchRevision(t, newRoundTripClient(t, "https://"+srv.Addr(), roots), "rest-")
}
