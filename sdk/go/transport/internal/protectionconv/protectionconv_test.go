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
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// wire answers from a reporter through the wire form.
type wire struct{ reporter *protection.Reporter }

func through(r *protection.Report, err error) (*transport.ProtectionReport, error) {
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	return FromJSON(data)
}

func (w wire) TenantProtectionReport(ctx context.Context, id string) (*transport.ProtectionReport, error) {
	return through(w.reporter.TenantStore(ctx, id))
}

func (w wire) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	return through(w.reporter.VolumePool(ctx, pool))
}

// The document the server writes comes back whole.
func TestFromJSON_KeepsTheWholeReport(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	require.NoError(t, protectiontest.CheckClient(t.Context(), wire{reporter}))
}

// What the server does not state stays unstated, and "not encrypted" is not
// read as unstated.
func TestFromJSON_KeepsUnstatedApartFromFalse(t *testing.T) {
	bare, err := FromJSON([]byte(`{"subject":{},"node_id":"7","barrier":{"scope":""}}`))
	require.NoError(t, err)
	require.Equal(t, &transport.ProtectionReport{NodeID: "7"}, bare)

	no := false
	plain, err := FromJSON([]byte(`{"encrypted":false,"raft_log":{"encrypted":false}}`))
	require.NoError(t, err)
	require.Equal(t, &transport.ProtectionReport{Encrypted: &no, RaftLog: &transport.RaftLogProtection{}}, plain)
}

func TestFromJSON_RefusesWhatIsNoReport(t *testing.T) {
	report, err := FromJSON([]byte(`<html>`))
	require.Error(t, err)
	require.Nil(t, report)
}
