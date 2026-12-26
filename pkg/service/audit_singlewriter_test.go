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

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/writemode"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// withUngatedInstance sets whether an ungated host writes the audit
// instance for one test: false is a build without qrdb_vlog, whose EmitOnce
// takes the single-writer path.
func withUngatedInstance(t *testing.T, on bool) {
	t.Helper()
	prev := ungatedHostAppliesAuditInstance
	ungatedHostAppliesAuditInstance = on
	t.Cleanup(func() { ungatedHostAppliesAuditInstance = prev })
}

// pagedAuditHost is an ungated host whose SyncRead answers the audit pages
// in order and records each filter, and whose proposals are recorded and
// answered with result (or err).
func pagedAuditHost(pages []*audit.Page, result sm.Result, err error) (*mockHost, *[]audit.Filter, *[][]byte) {
	var filters []audit.Filter
	var cmds [][]byte
	propose := func(cmd []byte) (sm.Result, error) {
		cmds = append(cmds, append([]byte(nil), cmd...))
		return result, err
	}
	return &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			q := query.(audit.QueryRequest) //nolint:errcheck // test fixture
			filters = append(filters, q.Filter)
			if len(filters) > len(pages) {
				return &audit.Page{}, nil
			}
			return pages[len(filters)-1], nil
		},
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			return propose(cmd)
		},
		proposeWithModeFn: func(_ context.Context, _ uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
			return propose(cmd)
		},
	}, &filters, &cmds
}

func TestReplicatedLogger_EmitOnceSingleWriter_DuplicateOnALaterPage(t *testing.T) {
	withUngatedInstance(t, false)
	pages := []*audit.Page{
		{Events: []audit.AuditEvent{tenantDeleted("del-0")}, Next: "page-2"},
		{Events: []audit.AuditEvent{tenantDeleted("del-1")}},
	}
	host, filters, cmds := pagedAuditHost(pages, sm.Result{Value: 1}, nil)
	logger := NewReplicatedLogger(&fixedShardResolver{host: host, shardID: 1})

	got, err := logger.EmitOnce(context.Background(), tenantDeleted("del-1"), "deletion_id")
	if err != nil || got {
		t.Fatalf("EmitOnce = %v, %v; want false, nil for a key already in the trail", got, err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("proposed %d commands, want none", len(*cmds))
	}
	if len(*filters) != 2 {
		t.Fatalf("queried %d pages, want 2", len(*filters))
	}
	first, second := (*filters)[0], (*filters)[1]
	if first.TenantID != "acme" || first.Resource != "tenant/acme" || first.Action != "tenant_deleted" || first.Cursor != "" {
		t.Fatalf("first filter = %+v, want acme tenant/acme tenant_deleted from the start", first)
	}
	if second.Cursor != "page-2" {
		t.Fatalf("second filter cursor = %q, want page-2", second.Cursor)
	}
}

func TestReplicatedLogger_EmitOnceSingleWriter_NewKeyAppends(t *testing.T) {
	withUngatedInstance(t, false)
	otherTenant := tenantDeleted("del-1")
	otherTenant.TenantID = "globex"
	pages := []*audit.Page{
		{Events: []audit.AuditEvent{tenantDeleted("del-0"), otherTenant}, Next: "page-2"},
		{Events: []audit.AuditEvent{tenantDeleted("del-2")}},
	}
	host, filters, cmds := pagedAuditHost(pages, sm.Result{Value: 1}, nil)
	logger := NewReplicatedLogger(&fixedShardResolver{host: host, shardID: 1})

	got, err := logger.EmitOnce(context.Background(), tenantDeleted("del-1"), "deletion_id")
	if err != nil || !got {
		t.Fatalf("EmitOnce = %v, %v; want true, nil for a new key", got, err)
	}
	if len(*filters) != 2 {
		t.Fatalf("queried %d pages, want 2", len(*filters))
	}
	if len(*cmds) != 1 {
		t.Fatalf("proposed %d commands, want 1", len(*cmds))
	}
	if op := (*cmds)[0][0]; op != protocol.OpAuditAppend {
		t.Fatalf("op = %d, want OpAuditAppend (%d)", op, protocol.OpAuditAppend)
	}
}

func TestReplicatedLogger_EmitOnceSingleWriter_QueryErrorIsTyped(t *testing.T) {
	withUngatedInstance(t, false)
	boom := errors.New("read failed")
	cases := []struct {
		name  string
		err   error
		check func(t *testing.T, err error)
	}{
		{"opaque", boom, func(t *testing.T, err error) {
			var re *ReadError
			if !errors.As(err, &re) || !errors.Is(err, boom) {
				t.Fatalf("err = %v, want *ReadError wrapping the read failure", err)
			}
		}},
		{"not leader", &quicraft.NotLeaderError{ShardID: 7, LeaderID: 3, LeaderAddress: "10.0.0.3:5000"}, func(t *testing.T, err error) {
			var nle *NotLeaderError
			if !errors.As(err, &nle) || nle.ShardID != 7 || nle.LeaderID != 3 || nle.LeaderAddress != "10.0.0.3:5000" {
				t.Fatalf("err = %v, want *NotLeaderError for shard 7 leader 3", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proposed := false
			host := &mockHost{
				syncReadFn: func(context.Context, uint64, interface{}) (interface{}, error) { return nil, tc.err },
				syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
					proposed = true
					return sm.Result{}, nil
				},
			}
			logger := NewReplicatedLogger(&fixedShardResolver{host: host, shardID: 7})
			got, err := logger.EmitOnce(context.Background(), tenantDeleted("del-1"), "deletion_id")
			if got {
				t.Fatal("EmitOnce reported an append after a failed check")
			}
			tc.check(t, err)
			if proposed {
				t.Fatal("EmitOnce proposed after a failed check")
			}
		})
	}
}

func TestReplicatedLogger_EmitOnceSingleWriter_AppendErrorIsReturned(t *testing.T) {
	withUngatedInstance(t, false)
	host, _, cmds := pagedAuditHost(nil, sm.Result{}, errors.New("propose failed"))
	logger := NewReplicatedLogger(&fixedShardResolver{host: host, shardID: 1})

	got, err := logger.EmitOnce(context.Background(), tenantDeleted("del-1"), "deletion_id")
	if err == nil || got {
		t.Fatalf("EmitOnce = %v, %v; want false and the append error", got, err)
	}
	if len(*cmds) != 1 {
		t.Fatalf("proposed %d commands, want 1", len(*cmds))
	}
}

func TestReplicatedLogger_EmitOnce_ResolverErrorIsReturned(t *testing.T) {
	boom := errors.New("no shard")
	logger := NewReplicatedLogger(&fixedShardResolver{err: boom})
	got, err := logger.EmitOnce(context.Background(), tenantDeleted("del-1"), "deletion_id")
	if got || !errors.Is(err, boom) {
		t.Fatalf("EmitOnce = %v, %v; want false and the resolver error", got, err)
	}
}

func TestReplicatedLogger_EmitOnce_UngatedInstanceOutcomes(t *testing.T) {
	withUngatedInstance(t, true)
	cases := []struct {
		name   string
		result sm.Result
		err    error
		want   bool
		check  func(t *testing.T, err error)
	}{
		{"appended", sm.Result{Value: 1}, nil, true, func(t *testing.T, err error) {
			if err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
		}},
		{"already present", sm.Result{Value: 0}, nil, false, func(t *testing.T, err error) {
			if err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
		}},
		{"refused", sm.Result{Data: protocol.EncodeLogRefusal(protocol.LogRefusalNotFound, 0, "malformed")}, nil, false, func(t *testing.T, err error) {
			var refused *AuditInstanceRefusedError
			if !errors.As(err, &refused) || refused.TenantID != "acme" || refused.Reason != "malformed" {
				t.Fatalf("err = %v, want *AuditInstanceRefusedError for acme", err)
			}
		}},
		{"propose failed", sm.Result{}, errors.New("propose failed"), false, func(t *testing.T, err error) {
			if err == nil {
				t.Fatal("err = nil, want the propose failure")
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			host, filters, cmds := pagedAuditHost(nil, tc.result, tc.err)
			logger := NewReplicatedLogger(&fixedShardResolver{host: host, shardID: 1})
			got, err := logger.EmitOnce(context.Background(), tenantDeleted("del-1"), "deletion_id")
			if got != tc.want {
				t.Fatalf("EmitOnce = %v, want %v", got, tc.want)
			}
			tc.check(t, err)
			if len(*filters) != 0 {
				t.Fatalf("queried the trail %d times; the audit instance decides on its own", len(*filters))
			}
			if len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpVerifiableLog {
				t.Fatalf("proposed %d commands, want one OpVerifiableLog", len(*cmds))
			}
		})
	}
}

func TestReplicatedLogger_EmitOnce_SetsAZeroTimestamp(t *testing.T) {
	withUngatedInstance(t, true)
	host, _, cmds := pagedAuditHost(nil, sm.Result{Value: 1}, nil)
	logger := NewReplicatedLogger(&fixedShardResolver{host: host, shardID: 1})
	ev := tenantDeleted("del-1")
	ev.Timestamp = time.Time{}
	if got, err := logger.EmitOnce(context.Background(), ev, "deletion_id"); err != nil || !got {
		t.Fatalf("EmitOnce = %v, %v; want true, nil", got, err)
	}
	if len(*cmds) != 1 {
		t.Fatalf("proposed %d commands, want 1", len(*cmds))
	}
}

func TestReplicatedLogger_DestinationID(t *testing.T) {
	if got := NewReplicatedLogger(nil).DestinationID(); got != "replicated" {
		t.Fatalf("DestinationID = %q, want replicated", got)
	}
}
