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

package grpc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	grpcserver "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestProtectionReport_RoundTrip: both reads arrive whole from the real
// server; an absent subject is an error, and so is a closed transport.
func TestProtectionReport_RoundTrip(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	srv := grpcserver.NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		grpcserver.WithProtectionReporter(reporter), grpcserver.WithTLS(sharedGRPCServerTLS))
	require.NoError(t, srv.Start())
	defer srv.Stop()
	tr, err := New(transport.WithAddress(srv.Addr()), sharedGRPCClientTLSOption())
	require.NoError(t, err)
	require.NoError(t, tr.Connect(t.Context()))

	require.NoError(t, protectiontest.CheckClient(t.Context(), tr))

	require.NoError(t, tr.Close())
	var closed *transport.ClosedError
	_, err = tr.TenantProtectionReport(t.Context(), protectiontest.Tenant)
	require.ErrorAs(t, err, &closed)
	_, err = tr.VolumePoolProtectionReport(t.Context(), protectiontest.Pool)
	require.ErrorAs(t, err, &closed)
}
