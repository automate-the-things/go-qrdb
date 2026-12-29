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

//go:build qrdb_etcd && !integration

package etcd

import (
	"context"
	"errors"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// historylessMVCC is an MVCC service over a state machine with no revision
// history, as the composer declares for the default pebble state machine.
type historylessMVCC struct {
	*mockMVCCKVServicer
	puts int
}

func (*historylessMVCC) KeepsRevisionHistory() bool { return false }

func newHistorylessMVCC() *historylessMVCC {
	h := &historylessMVCC{}
	h.mockMVCCKVServicer = &mockMVCCKVServicer{
		putWithLeaseFn: func(_ context.Context, key string, value []byte, _ int64) (*kv.KeyValue, error) {
			h.puts++
			return &kv.KeyValue{Key: []byte(key), Value: value}, nil
		},
	}
	return h
}

// An etcd put over a store with no revision history is refused before it
// is written: its answer would have to be revision 0.
func TestPut_RefusesAStoreWithoutRevisionHistory(t *testing.T) {
	mvcc := newHistorylessMVCC()
	srv := newTestKVServer(mvcc.mockMVCCKVServicer, nil)
	srv.mvccSvc = mvcc

	_, err := srv.Put(context.Background(), &pb.PutRequest{Key: []byte("k"), Value: []byte("v")})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Put = %v, want FailedPrecondition", err)
	}
	if mvcc.puts != 0 {
		t.Fatalf("the refused put was written %d times", mvcc.puts)
	}
}

// The etcd server does not start over a store with no revision history. TLS
// and an authorizer are configured (newStartable) so the auth-required gate
// Start also applies does not mask the one this test is about.
func TestServer_StartRequiresRevisionHistory(t *testing.T) {
	srv := newStartable("db", "127.0.0.1:0", WithMVCC(newHistorylessMVCC()))
	err := srv.Start()
	var required *RevisionHistoryRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("Start = %v, want *RevisionHistoryRequiredError", err)
	}
	if required.Error() == "" {
		t.Fatal("empty error message")
	}
}
