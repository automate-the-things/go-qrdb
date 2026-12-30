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
	"encoding/hex"
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// DatabaseHolderServicer is the share-holder custody of a database barrier
// under the shamir strategy: the same operations a tenant barrier's holders
// have, scoped to one database in the caller's tenant (docs/databases). A
// database barrier has the unseal domain only.
//
// It is additive to DatabaseServicer, as DatabaseCredentialCreator is:
// transports type-assert the resolved DatabaseServicer for it, and
// *DatabaseService implements it.
type DatabaseHolderServicer interface {
	// DatabaseBarrierOfficerRegister enrols a share holder of the database's
	// barrier. The authenticated caller is the enroller and may not enrol
	// itself.
	DatabaseBarrierOfficerRegister(ctx context.Context, name string, req *BarrierOfficerRegisterRequest) (*BarrierOfficerRegisterResult, error)
	// DatabaseBarrierOfficerList returns every holder with its claim state.
	DatabaseBarrierOfficerList(ctx context.Context, name string) ([]*BarrierOfficerStatus, error)
	// DatabaseBarrierShamirInitialize splits the database's new root key to
	// its enrolled holders, at the M-of-N the database was created with.
	DatabaseBarrierShamirInitialize(ctx context.Context, name string, policy seal.FactorPolicy) (*ShamirInitInfo, error)
	// DatabaseBarrierShareClaimBegin issues a holder's claim nonce.
	DatabaseBarrierShareClaimBegin(ctx context.Context, name, username, callerCertThumbprint string) (*BarrierShareClaimChallenge, error)
	// DatabaseBarrierShareClaimComplete delivers a holder's envelope once.
	DatabaseBarrierShareClaimComplete(ctx context.Context, name, username, nonceHex string, signature []byte, callerCertThumbprint string) (*BarrierShareClaimResult, error)
	// DatabaseBarrierQuorumBegin issues a holder's quorum challenge.
	DatabaseBarrierQuorumBegin(ctx context.Context, name string, req *QuorumBeginRequest) (*QuorumChallengeInfo, error)
	// DatabaseBarrierQuorumSubmit counts one authenticated holder's share.
	DatabaseBarrierQuorumSubmit(ctx context.Context, name string, req *QuorumSubmitRequest) (*QuorumOutcomeInfo, error)
	// DatabaseBarrierRekeyStart opens a rekey round.
	DatabaseBarrierRekeyStart(ctx context.Context, name string, threshold int, policy seal.FactorPolicy) (*QuorumRoundInfo, error)
	// DatabaseBarrierOfficerRevoke opens a rekey round that removes a holder.
	DatabaseBarrierOfficerRevoke(ctx context.Context, name, username string, threshold int) (*QuorumRoundInfo, error)
	// DatabaseBarrierOfficerUnenrol removes an enrolled holder before the
	// database's custody is initialized, when it holds no share; after it a
	// holder is removed by revocation (ceremony.ErrUnenrolInitialized).
	DatabaseBarrierOfficerUnenrol(ctx context.Context, name, username string) error
}

// Compile-time interface check.
var _ DatabaseHolderServicer = (*DatabaseService)(nil)

// databaseHolders resolves the holder authority and barrier of the named
// database's Shamir barrier after the ownership check every holder operation
// shares: a non-owning tenant is refused before it learns whether the
// database or its barrier exists.
func (s *DatabaseService) databaseHolders(ctx context.Context, name string) (*ceremony.ScopedCeremonyService, *seal.StorageBarrier, error) {
	db, err := s.barrierDatabase(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	return s.barrierMgr.Holders(name, db.TenantID())
}

// barrierDatabase resolves the named database for a holder operation: the
// ownership check every one of them shares, then a barrier manager to reach
// its barrier through.
func (s *DatabaseService) barrierDatabase(ctx context.Context, name string) (*database.Database, error) {
	db, err := s.authorizeDatabaseTenant(ctx, name)
	if err != nil {
		return nil, err
	}
	if s.barrierMgr == nil {
		return nil, &BarrierManagerNotConfiguredError{}
	}
	return db, nil
}

// DatabaseBarrierOfficerRegister implements DatabaseHolderServicer.
func (s *DatabaseService) DatabaseBarrierOfficerRegister(ctx context.Context, name string, req *BarrierOfficerRegisterRequest) (*BarrierOfficerRegisterResult, error) {
	holders, _, err := s.databaseHolders(ctx, name)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, ErrNilRequest
	}
	result, err := holders.RegisterOfficer(ctx, HolderRegistration(ctx, req))
	if err != nil {
		return nil, err
	}
	s.holderLog("database share holder registered", name, slog.String("username", req.Username))
	return &BarrierOfficerRegisterResult{
		CertPEM:       result.CertPEM,
		Role:          result.Role,
		Designated:    result.Designated,
		EncryptionKEM: result.EncryptionKEM,
		Factors:       result.Factors,
	}, nil
}

// DatabaseBarrierOfficerList implements DatabaseHolderServicer.
func (s *DatabaseService) DatabaseBarrierOfficerList(ctx context.Context, name string) ([]*BarrierOfficerStatus, error) {
	holders, _, err := s.databaseHolders(ctx, name)
	if err != nil {
		return nil, err
	}
	return holders.ListOfficers(ctx)
}

// DatabaseBarrierShamirInitialize implements DatabaseHolderServicer.
func (s *DatabaseService) DatabaseBarrierShamirInitialize(ctx context.Context, name string, policy seal.FactorPolicy) (*ShamirInitInfo, error) {
	db, err := s.barrierDatabase(ctx, name)
	if err != nil {
		return nil, err
	}
	params, err := s.barrierMgr.InitializeShamir(ctx, name, db.TenantID(), policy)
	if err != nil {
		return nil, err
	}
	// Initialization leaves the barrier unsealed: the database is usable.
	db.SetStatus(database.StatusOpen)
	return &ShamirInitInfo{Threshold: params.Threshold, TotalShares: params.TotalShares, ShareCount: params.ShareCount}, nil
}

// DatabaseBarrierShareClaimBegin implements DatabaseHolderServicer.
func (s *DatabaseService) DatabaseBarrierShareClaimBegin(ctx context.Context, name, username, callerCertThumbprint string) (*BarrierShareClaimChallenge, error) {
	holders, _, err := s.databaseHolders(ctx, name)
	if err != nil {
		return nil, err
	}
	challenge, err := holders.BeginClaimShare(ctx, username, callerCertThumbprint)
	if err != nil {
		return nil, err
	}
	return &BarrierShareClaimChallenge{NonceHex: hex.EncodeToString(challenge.Nonce), ExpiresAt: challenge.ExpiresAt}, nil
}

// DatabaseBarrierShareClaimComplete implements DatabaseHolderServicer.
func (s *DatabaseService) DatabaseBarrierShareClaimComplete(ctx context.Context, name, username, nonceHex string, signature []byte, callerCertThumbprint string) (*BarrierShareClaimResult, error) {
	holders, _, err := s.databaseHolders(ctx, name)
	if err != nil {
		return nil, err
	}
	result, err := holders.CompleteClaimShare(ctx, username, nonceHex, signature, callerCertThumbprint)
	if err != nil {
		return nil, err
	}
	s.holderLog("database share envelope claimed", name, slog.String("username", username))
	return &BarrierShareClaimResult{ShareIndex: result.ShareIndex, Envelope: result.Envelope}, nil
}

// DatabaseBarrierQuorumBegin implements DatabaseHolderServicer. A database
// barrier has the unseal domain only, whatever the request names.
func (s *DatabaseService) DatabaseBarrierQuorumBegin(ctx context.Context, name string, req *QuorumBeginRequest) (*QuorumChallengeInfo, error) {
	holders, barrier, err := s.databaseHolders(ctx, name)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, ErrNilRequest
	}
	return holders.BeginQuorum(ctx, barrier, req.Op, req.Username, req.Factor)
}

// DatabaseBarrierQuorumSubmit implements DatabaseHolderServicer. A completed
// seal round seals the database as SealDatabase does -- recorded cluster-wide
// first once the cluster has activated cluster-seal -- and a completed unseal
// round clears its record. Either is reflected on the database's status, and a
// completed rekey records the M-of-N it left, so the database reopens with
// the scheme its holders hold.
func (s *DatabaseService) DatabaseBarrierQuorumSubmit(ctx context.Context, name string, req *QuorumSubmitRequest) (*QuorumOutcomeInfo, error) {
	if req != nil {
		defer secure.Wipe(req.Share)
	}
	db, err := s.barrierDatabase(ctx, name)
	if err != nil {
		return nil, err
	}
	if !s.barrierMgr.RequiresQuorum(name, db.TenantID()) {
		return nil, &database.NotShamirBarrierError{Name: name}
	}
	if req == nil || len(req.Share) == 0 {
		return nil, ErrNilRequest
	}
	// Through the barrier manager's registry: an unseal is ordered against
	// the node seal and clears the database's pending node unseal.
	out, err := s.barrierMgr.SubmitHolderShare(ctx, name, db.TenantID(), &seal.HolderSubmission{
		Domain: seal.DomainUnseal,
		Op:     req.Op,
		Holder: req.Username,
		Proof: seal.HolderProof{
			ChallengeID:        req.ChallengeID,
			Factor:             req.Factor,
			Response:           req.Response,
			ResponseMetadata:   req.ResponseMetadata,
			PeerCertThumbprint: req.PeerCertThumbprint,
		},
		Share: req.Share,
	}, func() error { return s.sealOwnedDatabase(ctx, db) })
	if err != nil {
		return nil, err
	}
	if out.Complete {
		switch out.Op {
		case seal.OpUnseal:
			db.SetStatus(database.StatusOpen)
			// An unseal quorum clears the database's cluster seal record, as
			// UnsealDatabase does; if the clear cannot be written the barrier
			// is sealed again here.
			if err := s.clearDatabaseSeal(ctx, db); err != nil {
				return nil, err
			}
		case seal.OpSeal:
			db.SetStatus(database.StatusSealed)
		case seal.OpRekey:
			// The rekey has completed: the barrier holds the new key and the
			// old shares are dead. Recording the new M-of-N in the catalog
			// comes after, and a failure there must not report the rekey as
			// failed, which would tell the last holder their submission
			// did not count. The barrier's own record of the scheme is
			// already the new one; the catalog's is logged as stale.
			if out.Rekey != nil {
				if rerr := s.manager.RecordShamirScheme(db, out.Rekey.Threshold, out.Rekey.TotalShares); rerr != nil {
					s.holderWarn("database barrier rekey completed but its scheme was not recorded in the catalog", name,
						slog.Int("threshold", out.Rekey.Threshold), slog.Int("total", out.Rekey.TotalShares),
						slog.String("error", rerr.Error()))
				}
			}
		}
		s.holderLog("database barrier holder quorum complete", name, slog.String("op", string(out.Op)))
	}
	return QuorumOutcomeFrom(out), nil
}

// DatabaseBarrierRekeyStart implements DatabaseHolderServicer.
func (s *DatabaseService) DatabaseBarrierRekeyStart(ctx context.Context, name string, threshold int, policy seal.FactorPolicy) (*QuorumRoundInfo, error) {
	holders, barrier, err := s.databaseHolders(ctx, name)
	if err != nil {
		return nil, err
	}
	return holders.StartRekey(ctx, barrier, seal.RekeyParams{Threshold: threshold, Policy: policy})
}

// DatabaseBarrierOfficerRevoke implements DatabaseHolderServicer: a rekey
// round that removes the holder, refused when the remaining holders cannot
// meet the threshold.
func (s *DatabaseService) DatabaseBarrierOfficerRevoke(ctx context.Context, name, username string, threshold int) (*QuorumRoundInfo, error) {
	if username == "" {
		return nil, ceremony.ErrMissingUsername
	}
	holders, barrier, err := s.databaseHolders(ctx, name)
	if err != nil {
		return nil, err
	}
	return holders.StartRekey(ctx, barrier, seal.RekeyParams{Threshold: threshold, Remove: []string{username}})
}

// DatabaseBarrierOfficerUnenrol implements DatabaseHolderServicer: a holder
// enrolled by mistake, or one whose key is lost before custody is
// initialized, is removed without a quorum, and its slot is free for another.
func (s *DatabaseService) DatabaseBarrierOfficerUnenrol(ctx context.Context, name, username string) error {
	holders, _, err := s.databaseHolders(ctx, name)
	if err != nil {
		return err
	}
	if err := holders.UnenrolOfficer(ctx, username); err != nil {
		return err
	}
	s.holderLog("database share holder unenrolled", name, slog.String("username", username))
	return nil
}

// holderLog logs a database holder event when a logger is configured.
func (s *DatabaseService) holderLog(msg, name string, attrs ...slog.Attr) {
	s.holderLogAt(slog.LevelInfo, msg, name, attrs...)
}

// holderWarn logs a holder operation's degraded outcome.
func (s *DatabaseService) holderWarn(msg, name string, attrs ...slog.Attr) {
	s.holderLogAt(slog.LevelWarn, msg, name, attrs...)
}

// holderLogAt logs a holder operation at level, naming the database.
func (s *DatabaseService) holderLogAt(level slog.Level, msg, name string, attrs ...slog.Attr) {
	if s.logger == nil {
		return
	}
	s.logger.LogAttrs(context.Background(), level, msg, append([]slog.Attr{slog.String("database", name)}, attrs...)...)
}
