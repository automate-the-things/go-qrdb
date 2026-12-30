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

package quic

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/internal/ceremonyopts"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/holderpb"
)

// handleCeremonyInitialize performs the initialization ceremony by delegating
// to the ceremony service layer, issuing TLS and SO certificates from the
// server's configured CeremonyCA (WithCeremonyCA), mirroring the gRPC, REST,
// and MCP transports. The per-request SO and user PINs are decoded from the
// request payload and forwarded to the service layer.
//
// s.ceremonyCA is nil whenever this node's TLS identity is BYO (no CA
// private key configured) -- that is no longer refused here.
// ceremony.CeremonyService.Initialize supports ca == nil directly (the
// operator's own leaf certificate is the server identity, and no CA is
// needed to pin it), refusing only the two admin-credential paths that
// actually need one to sign with (CSR-sign, generate) via the typed
// *ceremony.AdminCredentialRequiresCAError the service layer already
// returns (go-qrdb#560 review item 5).
func (s *Server) handleCeremonyInitialize(ctx context.Context, payload []byte) ([]byte, error) {
	if s.ceremonySvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "ceremony"}
	}

	var req pb.CeremonyInitializeRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	// req.Secret (the unmarshaled request's own bytes) is consumed into a
	// *secure.Buffer by CeremonyInitFromPB, which this handler owns and
	// destroys once the service call below has finished with it.
	opts, err := holderpb.CeremonyInitFromPB(ctx, &req)
	if err != nil {
		return nil, err
	}
	defer ceremonyopts.Release(opts)

	result, err := s.ceremonySvc.CeremonyInitialize(ctx, s.ceremonyCA, opts)
	if err != nil {
		return nil, err
	}
	// resp owns an independent bytes.Clone of result.AdminKeyPEM
	// (holderpb.CeremonyInitToPB's own doc comment), so wiping result's
	// copy here, now that resp is fully built, cannot zero resp's bytes
	// out from under the still-pending marshal and send
	// (go-qrdb#560 review item 7: every transport, not only REST).
	resp := holderpb.CeremonyInitToPB(result)
	result.WipeAdminKeyPEM()
	return marshalReply(resp)
}

// handleCeremonyStatus returns the current ceremony state and SPKI pin.
func (s *Server) handleCeremonyStatus(ctx context.Context, _ []byte) ([]byte, error) {
	if s.ceremonySvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "ceremony"}
	}

	info, err := s.ceremonySvc.CeremonyStatus(ctx)
	if err != nil {
		return nil, err
	}

	resp, err := proto.Marshal(&pb.CeremonyStatusResponse{
		State:   info.State,
		SpkiPin: info.SPKIPin,
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleCeremonySignCSR signs a CSR during the ceremony for an officer or
// service, returning the issued certificate PEM.
func (s *Server) handleCeremonySignCSR(ctx context.Context, payload []byte) ([]byte, error) {
	if s.ceremonySvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "ceremony"}
	}

	var req pb.CeremonySignCSRRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	soPIN, err := sealPIN(ctx, req.GetSoPin())
	if err != nil {
		return nil, err
	}
	defer soPIN.Destroy()

	result, err := s.ceremonySvc.CeremonySignCSR(ctx, req.GetUsername(), soPIN, req.GetCsrPem(), req.GetRole())
	if err != nil {
		return nil, err
	}

	resp, err := proto.Marshal(&pb.CeremonySignCSRResponse{
		CertPem: string(result.CertPEM),
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}
