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
	"testing"

	"google.golang.org/grpc/codes"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
)

// noHolderDatabaseSvc is a database service without share-holder custody.
// The handlers only type-assert it; none of its methods is called.
type noHolderDatabaseSvc struct{ service.DatabaseServicer }

// dbHolderPeer is a context whose connection presents h's verified
// certificate.
func dbHolderPeer(h *servicetest.Holder) context.Context {
	return verifiedPeerContext(h.Cert)
}

// submitDBShare answers h's mtls challenge for op and submits its share.
func submitDBShare(t *testing.T, s *qrdbServiceServer, op string, h *servicetest.Holder) *pb.BarrierQuorumOutcome {
	t.Helper()
	ctx := context.Background()
	ch, err := s.DatabaseBarrierQuorumBegin(ctx, &pb.DatabaseBarrierQuorumBeginRequest{
		Database: "vault", Begin: &pb.BarrierQuorumBeginRequest{Op: op, Username: h.Name},
	})
	if err != nil {
		t.Fatalf("%s begin %s: %v", op, h.Name, err)
	}
	out, err := s.DatabaseBarrierQuorumSubmit(ctx, &pb.DatabaseBarrierQuorumSubmitRequest{
		Database: "vault",
		Submit: &pb.BarrierQuorumSubmitRequest{
			Op: op, Username: h.Name, ChallengeId: ch.GetChallengeId(), Factor: ch.GetFactor(),
			Response: h.Sign(t, ch.GetChallengeId(), ch.GetMethodData()[mtls.MethodDataPurpose], ch.GetNonce()), Share: h.Share(t),
		},
	})
	if err != nil {
		t.Fatalf("%s submit %s: %v", op, h.Name, err)
	}
	return out
}

// TestGRPCDatabaseHolders_Lifecycle drives a Shamir database's custody
// through the RPC handlers over a real database service: enrolment, listing,
// initialization, claims presenting each holder's certificate on the
// connection, a quorum seal and unseal, a rekey round and a revocation the
// remaining holders cannot satisfy.
func TestGRPCDatabaseHolders_Lifecycle(t *testing.T) {
	fx := servicetest.NewShamirDatabase(t, "vault", 2, 2)
	s := &qrdbServiceServer{databaseSvc: fx.Service}
	ctx := context.Background()
	holders := []*servicetest.Holder{servicetest.NewHolder(t, "alice"), servicetest.NewHolder(t, "bob")}

	for _, h := range holders {
		resp, err := s.DatabaseBarrierOfficerRegister(ctx, &pb.DatabaseBarrierOfficerRegisterRequest{
			Database: "vault", Officer: &pb.BarrierOfficerRegisterRequest{Username: h.Name, CsrPem: []byte(h.CSRPEM)},
		})
		if err != nil {
			t.Fatalf("register %s: %v", h.Name, err)
		}
		h.Enrolled(t, string(resp.GetCertPem()))
	}
	// A third holder of a 2-of-2 database is refused before initialization;
	// one enrolled by mistake is removed by unenrolment, without a quorum.
	extra := servicetest.NewHolder(t, "carol")
	_, err := s.DatabaseBarrierOfficerRegister(ctx, &pb.DatabaseBarrierOfficerRegisterRequest{
		Database: "vault", Officer: &pb.BarrierOfficerRegisterRequest{Username: extra.Name, CsrPem: []byte(extra.CSRPEM)},
	})
	requireCode(t, err, codes.FailedPrecondition)
	if _, err := s.DatabaseBarrierOfficerUnenrol(ctx, &pb.DatabaseBarrierOfficerUnenrolRequest{Database: "vault", Username: "bob"}); err != nil {
		t.Fatalf("unenrol bob: %v", err)
	}
	_, err = s.DatabaseBarrierOfficerUnenrol(ctx, &pb.DatabaseBarrierOfficerUnenrolRequest{Database: "vault", Username: "bob"})
	requireCode(t, err, codes.NotFound)
	resp, err := s.DatabaseBarrierOfficerRegister(ctx, &pb.DatabaseBarrierOfficerRegisterRequest{
		Database: "vault", Officer: &pb.BarrierOfficerRegisterRequest{Username: "bob", CsrPem: []byte(holders[1].CSRPEM)},
	})
	if err != nil {
		t.Fatalf("re-register bob: %v", err)
	}
	holders[1].Enrolled(t, string(resp.GetCertPem()))
	list, err := s.DatabaseBarrierOfficerList(ctx, &pb.DatabaseBarrierOfficerListRequest{Database: "vault"})
	if err != nil || len(list.GetOfficers()) != 2 {
		t.Fatalf("list = %v, %v", list, err)
	}
	init, err := s.DatabaseBarrierShamirInitialize(ctx, &pb.DatabaseBarrierShamirInitializeRequest{Database: "vault"})
	if err != nil || init.GetThreshold() != 2 || init.GetTotalShares() != 2 || init.GetShareCount() != 2 {
		t.Fatalf("initialize = %v, %v", init, err)
	}

	for _, h := range holders {
		_, err := s.DatabaseBarrierShareClaimBegin(ctx, &pb.DatabaseBarrierShareClaimBeginRequest{
			Database: "vault", Claim: &pb.BarrierShareClaimBeginRequest{Username: h.Name},
		})
		requireCode(t, err, codes.Unauthenticated)
		// The holder's own certificate, presented but verified by no one,
		// binds nothing either.
		_, err = s.DatabaseBarrierShareClaimBegin(unverifiedPeerContext(h.Cert), &pb.DatabaseBarrierShareClaimBeginRequest{
			Database: "vault", Claim: &pb.BarrierShareClaimBeginRequest{Username: h.Name},
		})
		requireCode(t, err, codes.Unauthenticated)
		_, err = s.DatabaseBarrierShareClaimComplete(unverifiedPeerContext(h.Cert), &pb.DatabaseBarrierShareClaimCompleteRequest{
			Database: "vault", Claim: &pb.BarrierShareClaimCompleteRequest{Username: h.Name, NonceHex: "ab", Signature: []byte("sig")},
		})
		requireCode(t, err, codes.Unauthenticated)
		peerCtx := dbHolderPeer(h)
		begin, err := s.DatabaseBarrierShareClaimBegin(peerCtx, &pb.DatabaseBarrierShareClaimBeginRequest{
			Database: "vault", Claim: &pb.BarrierShareClaimBeginRequest{Username: h.Name},
		})
		if err != nil {
			t.Fatalf("claim begin %s: %v", h.Name, err)
		}
		done, err := s.DatabaseBarrierShareClaimComplete(peerCtx, &pb.DatabaseBarrierShareClaimCompleteRequest{
			Database: "vault",
			Claim:    &pb.BarrierShareClaimCompleteRequest{Username: h.Name, NonceHex: begin.GetNonceHex(), Signature: h.SignClaimHex(t, "vault", begin.GetNonceHex())},
		})
		if err != nil {
			t.Fatalf("claim complete %s: %v", h.Name, err)
		}
		h.Envelope = done.GetEnvelope()
	}

	for _, op := range []string{"seal", "unseal"} {
		submitDBShare(t, s, op, holders[0])
		if out := submitDBShare(t, s, op, holders[1]); !out.GetComplete() {
			t.Fatalf("%s quorum = %v", op, out)
		}
	}

	round, err := s.DatabaseBarrierRekeyStart(ctx, &pb.DatabaseBarrierRekeyStartRequest{Database: "vault", Threshold: 2})
	if err != nil || round.GetOp() != "rekey" {
		t.Fatalf("rekey start = %v, %v", round, err)
	}
	_, err = s.DatabaseBarrierOfficerRevoke(ctx, &pb.DatabaseBarrierOfficerRevokeRequest{Database: "vault", Username: "bob", Threshold: 2})
	requireCode(t, err, codes.FailedPrecondition)
	// Initialized, a holder is removed by revocation only.
	_, err = s.DatabaseBarrierOfficerUnenrol(ctx, &pb.DatabaseBarrierOfficerUnenrolRequest{Database: "vault", Username: "bob"})
	requireCode(t, err, codes.FailedPrecondition)
}

// TestGRPCDatabaseHolders_Refusals covers the handlers' own refusals: an
// absent database, a request the conversion rejects, and a database service
// without share-holder custody.
func TestGRPCDatabaseHolders_Refusals(t *testing.T) {
	fx := servicetest.NewShamirDatabase(t, "vault", 2, 2)
	s := &qrdbServiceServer{databaseSvc: fx.Service}
	ctx := context.Background()

	// Every caller, the system tenant's included, is ownership-checked
	// first: an absent database is NotFound before any barrier is consulted.
	_, err := s.DatabaseBarrierOfficerList(ctx, &pb.DatabaseBarrierOfficerListRequest{Database: "absent"})
	requireCode(t, err, codes.NotFound)
	_, err = s.DatabaseBarrierOfficerRegister(ctx, &pb.DatabaseBarrierOfficerRegisterRequest{
		Database: "vault", Officer: &pb.BarrierOfficerRegisterRequest{Username: "a", Factors: []*pb.HolderFactorEnrolment{{Name: "fido2", ParamsJson: []byte("{")}}},
	})
	if err == nil {
		t.Fatal("registering malformed factor parameters succeeded")
	}

	bare := &qrdbServiceServer{databaseSvc: noHolderDatabaseSvc{}}
	calls := map[string]func() error{
		"OfficerRegister": func() error {
			_, err := bare.DatabaseBarrierOfficerRegister(ctx, &pb.DatabaseBarrierOfficerRegisterRequest{Database: "vault"})
			return err
		},
		"OfficerList": func() error {
			_, err := bare.DatabaseBarrierOfficerList(ctx, &pb.DatabaseBarrierOfficerListRequest{Database: "vault"})
			return err
		},
		"ShamirInitialize": func() error {
			_, err := bare.DatabaseBarrierShamirInitialize(ctx, &pb.DatabaseBarrierShamirInitializeRequest{Database: "vault"})
			return err
		},
		"ShareClaimBegin": func() error {
			_, err := bare.DatabaseBarrierShareClaimBegin(ctx, &pb.DatabaseBarrierShareClaimBeginRequest{Database: "vault"})
			return err
		},
		"ShareClaimComplete": func() error {
			_, err := bare.DatabaseBarrierShareClaimComplete(ctx, &pb.DatabaseBarrierShareClaimCompleteRequest{Database: "vault"})
			return err
		},
		"QuorumBegin": func() error {
			_, err := bare.DatabaseBarrierQuorumBegin(ctx, &pb.DatabaseBarrierQuorumBeginRequest{Database: "vault"})
			return err
		},
		"QuorumSubmit": func() error {
			_, err := bare.DatabaseBarrierQuorumSubmit(ctx, &pb.DatabaseBarrierQuorumSubmitRequest{Database: "vault"})
			return err
		},
		"RekeyStart": func() error {
			_, err := bare.DatabaseBarrierRekeyStart(ctx, &pb.DatabaseBarrierRekeyStartRequest{Database: "vault"})
			return err
		},
		"OfficerRevoke": func() error {
			_, err := bare.DatabaseBarrierOfficerRevoke(ctx, &pb.DatabaseBarrierOfficerRevokeRequest{Database: "vault"})
			return err
		},
		"OfficerUnenrol": func() error {
			_, err := bare.DatabaseBarrierOfficerUnenrol(ctx, &pb.DatabaseBarrierOfficerUnenrolRequest{Database: "vault"})
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) { requireCode(t, call(), codes.Unimplemented) })
	}
}
