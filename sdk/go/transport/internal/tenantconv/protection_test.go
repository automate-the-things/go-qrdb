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

package tenantconv

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	apigrpc "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// wire answers from a reporter through the wire form.
type wire struct{ reporter *protection.Reporter }

func through(r *protection.Report, err error) (*transport.ProtectionReport, error) {
	if err != nil {
		return nil, err
	}
	return ToProtectionReport(apigrpc.ProtectionReportToProto(r)), nil
}

func (w wire) TenantProtectionReport(ctx context.Context, id string) (*transport.ProtectionReport, error) {
	return through(w.reporter.TenantStore(ctx, id))
}

func (w wire) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	return through(w.reporter.VolumePool(ctx, pool))
}

// The message the server writes comes back whole.
func TestToProtectionReport_KeepsTheWholeReport(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	require.NoError(t, protectiontest.CheckClient(t.Context(), wire{reporter}))
}

// What the server does not state stays unstated, and "not encrypted" is not
// read as unstated.
func TestToProtectionReport_KeepsUnstatedApartFromFalse(t *testing.T) {
	require.Equal(t, &transport.ProtectionReport{NodeID: "7"}, ToProtectionReport(&pb.ProtectionReport{NodeId: "7"}))

	no := false
	require.Equal(t, &transport.ProtectionReport{Encrypted: &no, RaftLog: &transport.RaftLogProtection{}},
		ToProtectionReport(&pb.ProtectionReport{Encrypted: &no, RaftLog: &pb.RaftLogProtection{}}))
}
