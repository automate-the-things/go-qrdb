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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package quic

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestHandleBarrierChangePassphrase_OverlappingChangeIsAborted drives a
// passphrase change into a barrier on which another change is in flight:
// the real refusal, not an injected one, frames as Aborted with the reason
// that names seal.ErrRootKeyWriteInProgress, so a client can tell it apart
// and retry.
func TestHandleBarrierChangePassphrase_OverlappingChangeIsAborted(t *testing.T) {
	barrier, release := sealtest.PassphraseChangeInFlight(t, "first", "second")
	srv := newTestServer(&mockKVService{}, &mockAdminService{},
		WithBarrierService(service.NewBarrierService(barrier)), WithPINBackend(pintest.NewSOPINBackend(t)))
	payload, _ := proto.Marshal(&pb.BarrierChangePassphraseRequest{SoPin: pintest.ThrottledSOPIN, Current: []byte("first"), Next: []byte("third")})

	_, err := srv.handleBarrierChangePassphrase(context.Background(), payload)
	if !errors.Is(err, seal.ErrRootKeyWriteInProgress) {
		t.Fatalf("err = %v, want ErrRootKeyWriteInProgress", err)
	}
	if st := ServiceErrorStatus(err); st != wire.StatusAborted {
		t.Fatalf("status = %d, want StatusAborted (%d)", st, wire.StatusAborted)
	}
	p := errorPayloadOf(err)
	if p.Info == nil || p.Info.Reason != transport.ReasonBarrierRootKeyWriteInProgress {
		t.Fatalf("error info = %+v, want reason %q", p.Info, transport.ReasonBarrierRootKeyWriteInProgress)
	}
	if got := transport.RefusalError(p.Info.Reason, p.Info.Metadata); !errors.Is(got, seal.ErrRootKeyWriteInProgress) {
		t.Fatalf("RefusalError(%q) = %v, want ErrRootKeyWriteInProgress", p.Info.Reason, got)
	}
	release()
}
