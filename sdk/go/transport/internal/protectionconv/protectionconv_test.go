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

package protectionconv

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	apigrpc "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// converted reads a reporter and converts its answer from one wire form.
type converted struct {
	reporter *protection.Reporter
	convert  func(*protection.Report) (*transport.ProtectionReport, error)
}

func (c converted) through(r *protection.Report, err error) (*transport.ProtectionReport, error) {
	if err != nil {
		return nil, err
	}
	return c.convert(r)
}

func (c converted) TenantProtectionReport(ctx context.Context, id string) (*transport.ProtectionReport, error) {
	return c.through(c.reporter.TenantStore(ctx, id))
}

func (c converted) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	return c.through(c.reporter.VolumePool(ctx, pool))
}

// Both wire forms the server writes come back whole.
func TestConversions_KeepTheWholeReport(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	for name, convert := range map[string]func(*protection.Report) (*transport.ProtectionReport, error){
		"proto": func(r *protection.Report) (*transport.ProtectionReport, error) {
			return FromProto(apigrpc.ProtectionReportToProto(r)), nil
		},
		"json": func(r *protection.Report) (*transport.ProtectionReport, error) {
			data, err := json.Marshal(r)
			if err != nil {
				return nil, err
			}
			return FromJSON(data)
		},
	} {
		require.NoError(t, protectiontest.CheckClient(t.Context(), converted{reporter, convert}), name)
	}
}

// What the server does not state stays unstated, and "not encrypted" is not
// read as unstated.
func TestConversions_KeepUnstatedApartFromFalse(t *testing.T) {
	bare := FromProto(&pb.ProtectionReport{NodeId: "7"})
	require.Equal(t, &transport.ProtectionReport{NodeID: "7"}, bare)
	fromJSON, err := FromJSON([]byte(`{"subject":{},"node_id":"7","barrier":{"scope":""}}`))
	require.NoError(t, err)
	require.Equal(t, bare, fromJSON)

	no := false
	plain := &transport.ProtectionReport{Encrypted: &no, RaftLog: &transport.RaftLogProtection{}}
	require.Equal(t, plain, FromProto(&pb.ProtectionReport{Encrypted: &no, RaftLog: &pb.RaftLogProtection{}}))
	fromJSON, err = FromJSON([]byte(`{"encrypted":false,"raft_log":{"encrypted":false}}`))
	require.NoError(t, err)
	require.Equal(t, plain, fromJSON)
}

func TestFromJSON_RefusesWhatIsNoReport(t *testing.T) {
	report, err := FromJSON([]byte(`<html>`))
	require.Error(t, err)
	require.Nil(t, report)
}
