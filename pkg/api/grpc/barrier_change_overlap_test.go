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

package grpc

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestGRPCBarrierChangePassphrase_OverlappingChangeIsAborted drives a
// passphrase change into a barrier on which another change is in flight:
// the real refusal, not an injected one, is Aborted and carries the reason
// that names seal.ErrRootKeyWriteInProgress, so a client can tell it apart
// and retry.
func TestGRPCBarrierChangePassphrase_OverlappingChangeIsAborted(t *testing.T) {
	barrier, release := sealtest.PassphraseChangeInFlight(t, "first", "second")
	s := &qrdbServiceServer{barrierSvc: service.NewBarrierService(barrier), pinBackend: pintest.NewSOPINBackend(t)}

	_, err := s.BarrierChangePassphrase(context.Background(),
		&pb.BarrierChangePassphraseRequest{Current: []byte("first"), Next: []byte("third"), SoPin: pintest.ThrottledSOPIN})
	st, _ := status.FromError(err)
	if st.Code() != codes.Aborted {
		t.Fatalf("code = %v, want Aborted (err %v)", st.Code(), err)
	}
	reason, md, ok := refusalFromStatus(st)
	if !ok || reason != transport.ReasonBarrierRootKeyWriteInProgress {
		t.Fatalf("refusal = %q, %v; want %q", reason, ok, transport.ReasonBarrierRootKeyWriteInProgress)
	}
	if got := transport.RefusalError(reason, md); !errors.Is(got, seal.ErrRootKeyWriteInProgress) {
		t.Fatalf("RefusalError(%q) = %v, want ErrRootKeyWriteInProgress", reason, got)
	}
	release()
}
