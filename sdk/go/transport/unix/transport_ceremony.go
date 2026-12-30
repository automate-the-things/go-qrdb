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

package unix

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/holderconv"
)

// Compile-time interface assertion.
var _ transport.CeremonyClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// CeremonyClient implementation
// ---------------------------------------------------------------------------

// CeremonyInitialize starts the initialization ceremony.
func (t *Transport) CeremonyInitialize(ctx context.Context, req *transport.CeremonyInitializeRequest) (*transport.CeremonyInitializeResponse, error) {
	defer req.WipePINs()
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := transport.RefuseConsumedPINs("CeremonyInitialize", req); err != nil {
		return nil, err
	}
	if err := t.requireTLS(req); err != nil {
		return nil, err
	}
	// The SO PIN travels in the request's own so_pin field; it comes from the
	// PIN bound by transport.WithSOPIN when the request carries none.
	soPIN, err := transport.ResolveSOPIN(ctx, "CeremonyInitialize", req.SOPin)
	if err != nil {
		return nil, err
	}
	defer soPIN.Wipe()
	resolved := *req
	resolved.SOPin = soPIN
	in, err := holderconv.CeremonyInitToPB(&resolved)
	if err != nil {
		return nil, err
	}
	resp, err := t.client.CeremonyInitialize(ctx, in)
	if err != nil {
		return nil, mapGRPCError("CeremonyInitialize", err)
	}
	return holderconv.CeremonyInitFromPB(resp), nil
}

// CeremonyStatus returns the current ceremony state.
func (t *Transport) CeremonyStatus(ctx context.Context) (*transport.CeremonyStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.CeremonyStatus(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, mapGRPCError("CeremonyStatus", err)
	}
	return &transport.CeremonyStatusResponse{
		State:   resp.GetState(),
		SPKIPin: resp.GetSpkiPin(),
	}, nil
}

// CeremonySignCSR submits a CSR for signing during or after the ceremony.
func (t *Transport) CeremonySignCSR(ctx context.Context, req *transport.SignCSRInitRequest) (*transport.SignCSRInitResponse, error) {
	defer req.WipePINs()
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := transport.RefuseConsumedPINs("CeremonySignCSR", req); err != nil {
		return nil, err
	}
	if err := t.requireTLS(req); err != nil {
		return nil, err
	}
	// The SO PIN travels in the request's own so_pin field too, which the
	// server reads; it comes from the PIN bound by transport.WithSOPIN when
	// the request carries none, exactly as on QUIC.
	soPIN, err := transport.ResolveSOPIN(ctx, "CeremonySignCSR", req.SOPin)
	if err != nil {
		return nil, err
	}
	defer soPIN.Wipe()
	resp, err := t.client.CeremonySignCSR(ctx, &pb.CeremonySignCSRRequest{
		Username: req.Username,
		SoPin:    string(soPIN),
		CsrPem:   req.CSRPEM,
		Role:     req.Role,
	})
	if err != nil {
		return nil, mapGRPCError("CeremonySignCSR", err)
	}
	return &transport.SignCSRInitResponse{
		CertPEM: resp.GetCertPem(),
	}, nil
}
