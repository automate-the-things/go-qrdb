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
	"time"

	"google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// userAuthFactorServer implements the generated pb.UserAuthFactorServiceServer.
type userAuthFactorServer struct {
	pb.UnimplementedUserAuthFactorServiceServer

	svc service.UserAuthFactorServicer
	// userSvc resolves the user record after a factor login so the response
	// can be enriched with username, tenant, and role set. Optional: when nil
	// the login response carries only the resolved user ID and factor.
	userSvc user.UserServicer
}

// RegisterUserAuthFactorService registers the user-side auth factor service
// with a gRPC server. When svc is nil, the service is not registered. The
// userSvc is optional and enriches the login response with the user's
// username, tenant, and roles; a nil userSvc leaves those fields empty.
func RegisterUserAuthFactorService(srv *grpc.Server, svc service.UserAuthFactorServicer, userSvc user.UserServicer) {
	if svc == nil {
		return
	}
	pb.RegisterUserAuthFactorServiceServer(srv, &userAuthFactorServer{svc: svc, userSvc: userSvc})
}

// Add handles the UserAuthFactorService.Add RPC.
func (s *userAuthFactorServer) Add(ctx context.Context, req *pb.UserAuthFactorAddRequest) (*pb.UserAuthFactorAddResponse, error) {
	factor := userFactorFromAddProto(req)
	cond := auth.FactorAddConditionOf(req.GetIfNoActiveType(), req.ExpectedFactorSetVersion)
	version, err := service.AddAuthFactor(ctx, s.svc, req.GetUserId(), factor, cond)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.UserAuthFactorAddResponse{Factor: userFactorToProto(factor), FactorSetVersion: version}, nil
}

// List handles the UserAuthFactorService.List RPC.
func (s *userAuthFactorServer) List(ctx context.Context, req *pb.UserAuthFactorListRequest) (*pb.UserAuthFactorListResponse, error) {
	factors, version, err := service.ListAuthFactors(ctx, s.svc, req.GetUserId())
	if err != nil {
		return nil, mapServiceError(err)
	}
	resp := &pb.UserAuthFactorListResponse{
		Factors:          make([]*pb.UserAuthFactorRecord, len(factors)),
		Total:            int32(len(factors)), //nolint:gosec // factor count is bounded
		FactorSetVersion: version,
	}
	for i, f := range factors {
		resp.Factors[i] = userFactorToProto(f)
	}
	return resp, nil
}

// Get handles the UserAuthFactorService.Get RPC.
func (s *userAuthFactorServer) Get(ctx context.Context, req *pb.UserAuthFactorGetRequest) (*pb.UserAuthFactorGetResponse, error) {
	factor, err := s.svc.Get(ctx, req.GetFactorId())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.UserAuthFactorGetResponse{Factor: userFactorToProto(factor)}, nil
}

// Remove handles the UserAuthFactorService.Remove RPC.
func (s *userAuthFactorServer) Remove(ctx context.Context, req *pb.UserAuthFactorRemoveRequest) (*pb.UserAuthFactorRemoveResponse, error) {
	if err := s.svc.Remove(ctx, req.GetFactorId(), req.GetForce()); err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.UserAuthFactorRemoveResponse{Status: "revoked"}, nil
}

// Delete implements UserAuthFactorServiceServer.Delete.
func (s *userAuthFactorServer) Delete(ctx context.Context, req *pb.UserAuthFactorDeleteRequest) (*pb.UserAuthFactorDeleteResponse, error) {
	if err := s.svc.Delete(ctx, req.GetFactorId(), req.GetForce()); err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.UserAuthFactorDeleteResponse{Status: "deleted"}, nil
}

// Rotate handles the UserAuthFactorService.Rotate RPC.
func (s *userAuthFactorServer) Rotate(ctx context.Context, req *pb.UserAuthFactorRotateRequest) (*pb.UserAuthFactorRotateResponse, error) {
	newFactor := userFactorFromNewFactorProto(req.GetNewFactor())
	if err := s.svc.Rotate(ctx, req.GetOldFactorId(), newFactor); err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.UserAuthFactorRotateResponse{NewFactor: userFactorToProto(newFactor)}, nil
}

// Relabel handles the UserAuthFactorService.Relabel RPC.
func (s *userAuthFactorServer) Relabel(ctx context.Context, req *pb.UserAuthFactorRelabelRequest) (*pb.UserAuthFactorRelabelResponse, error) {
	if err := s.svc.Relabel(ctx, req.GetFactorId(), req.GetLabel()); err != nil {
		return nil, mapServiceError(err)
	}
	factor, err := s.svc.Get(ctx, req.GetFactorId())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.UserAuthFactorRelabelResponse{Factor: userFactorToProto(factor)}, nil
}

// Login handles the UserAuthFactorService.Login RPC.
func (s *userAuthFactorServer) Login(ctx context.Context, req *pb.UserAuthFactorLoginRequest) (*pb.UserAuthFactorLoginResponse, error) {
	factor, err := s.svc.LookupByCredentialKey(ctx, auth.AuthFactorType(req.GetType()), req.GetLookupKey())
	if err != nil {
		return nil, mapServiceError(err)
	}
	resp := &pb.UserAuthFactorLoginResponse{
		UserId: factor.UserID,
		Active: true,
		Factor: userFactorToProto(factor),
	}
	// Enrich the response from the user service, when wired. The factor login
	// yields only the user ID; resolve the full record so username, tenant,
	// and roles reach the client. Best-effort: a lookup failure leaves the
	// base identifiers intact rather than failing an authenticated login.
	if s.userSvc != nil && factor.UserID != 0 {
		if u, uErr := s.userSvc.GetUser(ctx, factor.UserID); uErr == nil && u != nil {
			resp.Username = u.Username
			resp.TenantId = u.TenantID
			resp.Roles = u.RoleIDs
			resp.Active = u.CanAuthenticate()
		}
	}
	return resp, nil
}

// ---------------------------------------------------------------------------
// Proto conversion helpers
// ---------------------------------------------------------------------------

// userFactorToProto converts an auth.AuthFactor to its protobuf wire shape.
func userFactorToProto(f *auth.AuthFactor) *pb.UserAuthFactorRecord {
	if f == nil {
		return &pb.UserAuthFactorRecord{}
	}
	r := &pb.UserAuthFactorRecord{
		Id:             f.ID,
		UserId:         f.UserID,
		Type:           string(f.Type),
		Label:          f.Label,
		Credential:     f.Credential,
		SpkiCredential: f.SPKICredential,
		Metadata:       f.Metadata,
		RegisteredAt:   f.RegisteredAt.UTC().Format(time.RFC3339),
		CreatedBy:      f.CreatedBy,
	}
	if f.LastUsedAt != nil {
		r.LastUsedAt = f.LastUsedAt.UTC().Format(time.RFC3339)
	}
	if f.RevokedAt != nil {
		r.RevokedAt = f.RevokedAt.UTC().Format(time.RFC3339)
	}
	return r
}

// userFactorFromAddProto constructs an auth.AuthFactor from an Add request.
func userFactorFromAddProto(req *pb.UserAuthFactorAddRequest) *auth.AuthFactor {
	return &auth.AuthFactor{
		UserID:         req.GetUserId(),
		Type:           auth.AuthFactorType(req.GetType()),
		Label:          req.GetLabel(),
		Credential:     req.GetCredential(),
		SPKICredential: req.GetSpkiCredential(),
		Metadata:       req.GetMetadata(),
		CreatedBy:      req.GetCreatedBy(),
	}
}

// userFactorFromNewFactorProto constructs an auth.AuthFactor from a Rotate
// new-factor message.
func userFactorFromNewFactorProto(req *pb.UserAuthFactorNewFactor) *auth.AuthFactor {
	if req == nil {
		return &auth.AuthFactor{}
	}
	return &auth.AuthFactor{
		UserID:         req.GetUserId(),
		Type:           auth.AuthFactorType(req.GetType()),
		Label:          req.GetLabel(),
		Credential:     req.GetCredential(),
		SPKICredential: req.GetSpkiCredential(),
		Metadata:       req.GetMetadata(),
		CreatedBy:      req.GetCreatedBy(),
	}
}
