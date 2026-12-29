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

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/volume/volumetest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestProtectionReport_RoundTrip: both reads arrive whole from the real
// server; an absent subject is an error, and so is a closed transport.
func TestProtectionReport_RoundTrip(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	serverTLS, roots := generateRoundTripTLSConfig(t)
	srv := restserver.NewServer(nil, roundTripAdminStub{}, "127.0.0.1:0", restserver.WithProtectionReporter(reporter),
		restserver.WithVolumeService(&volumetest.Service{T: t}), restserver.WithTLS(serverTLS))
	require.NoError(t, srv.Start())
	defer srv.Stop()
	tr := newRoundTripClient(t, "https://"+srv.Addr(), roots)

	require.NoError(t, protectiontest.CheckClient(t.Context(), tr))

	require.NoError(t, tr.Close())
	var closed *transport.ClosedError
	_, err := tr.TenantProtectionReport(t.Context(), protectiontest.Tenant)
	require.ErrorAs(t, err, &closed)
	_, err = tr.VolumePoolProtectionReport(t.Context(), protectiontest.Pool)
	require.ErrorAs(t, err, &closed)
}
