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
	"math"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Credential handlers
//
// All eight handlers are 1:1 wrappers around service.CredentialServicer.
// They validate that the credential service was wired into the server,
// translate proto request types into service inputs, and rely on the shared
// mapServiceError (error_status.go) to translate
// service-layer errors back into appropriate gRPC status codes.
// ---------------------------------------------------------------------------

// CredentialSubmit submits a named credential value through the configured
// credential management strategy.
func (s *qrdbServiceServer) CredentialSubmit(ctx context.Context, req *pb.CredentialSubmitRequest) (*emptypb.Empty, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	if err := s.credentialSvc.CredentialSubmit(ctx, req.GetName(), req.GetValue()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialStrategy returns the active credential management strategy name.
func (s *qrdbServiceServer) CredentialStrategy(ctx context.Context, _ *emptypb.Empty) (*pb.CredentialStrategyResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	strategy, err := s.credentialSvc.CredentialStrategy(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.CredentialStrategyResponse{Strategy: strategy}, nil
}

// CredentialDelete removes a named credential and all of its non-current
// historical versions.
func (s *qrdbServiceServer) CredentialDelete(ctx context.Context, req *pb.CredentialDeleteRequest) (*emptypb.Empty, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	if err := s.credentialSvc.CredentialDelete(ctx, req.GetName()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialList returns the sorted names of every stored credential. Values
// are never returned by enumeration.
func (s *qrdbServiceServer) CredentialList(ctx context.Context, _ *pb.CredentialListRequest) (*pb.CredentialListResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	names, err := s.credentialSvc.CredentialList(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.CredentialListResponse{
		Names: names,
	}, nil
}

// CredentialRotate atomically replaces the current value of a credential.
// When grace_period_seconds > 0 the previous version remains retrievable by
// version number until the grace period elapses.
func (s *qrdbServiceServer) CredentialRotate(ctx context.Context, req *pb.CredentialRotateRequest) (*pb.CredentialRotateResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	result, err := s.credentialSvc.CredentialRotate(ctx, req.GetName(), credentials.RotateOptions{
		NewValue:    req.GetNewValue(),
		GracePeriod: time.Duration(req.GetGracePeriodSeconds()) * time.Second,
	})
	if err != nil {
		return nil, mapServiceError(err)
	}
	var graceUntilUnix int64
	if !result.GraceUntil.IsZero() {
		graceUntilUnix = result.GraceUntil.Unix()
	}
	return &pb.CredentialRotateResponse{
		Name:            result.Name,
		PreviousVersion: result.PreviousVersion,
		NewVersion:      result.NewVersion,
		GraceUntilUnix:  graceUntilUnix,
	}, nil
}

// CredentialSetRotationPolicy sets a credential's scheduled rotation policy.
// A refused policy is codes.InvalidArgument.
func (s *qrdbServiceServer) CredentialSetRotationPolicy(ctx context.Context, req *pb.CredentialSetRotationPolicyRequest) (*emptypb.Empty, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	policy, err := service.CredentialRotationPolicyFromWire(req.GetEnabled(), req.GetInterval(), int(req.GetRetainVersions()))
	if err != nil {
		return nil, mapServiceError(err)
	}
	if err := s.credentialSvc.CredentialSetRotationPolicy(ctx, req.GetName(), policy); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialRotationPolicy returns a credential's scheduled rotation policy
// and the time of its next scheduled rotation.
func (s *qrdbServiceServer) CredentialRotationPolicy(ctx context.Context, req *pb.CredentialRotationPolicyRequest) (*pb.CredentialRotationPolicyResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	status, err := s.credentialSvc.CredentialRotationPolicy(ctx, req.GetName())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.CredentialRotationPolicyResponse{
		Name:           req.GetName(),
		Enabled:        status.Policy.Enabled,
		Interval:       status.WireInterval(),
		RetainVersions: int32(min(status.Policy.RetainVersions, math.MaxInt32)), //nolint:gosec // clamped to the int32 range
		NextRotation:   status.WireNextRotation(),
	}, nil
}

// CredentialMigrationConflicts lists the caller's store's migration
// conflicts. No value is returned.
func (s *qrdbServiceServer) CredentialMigrationConflicts(ctx context.Context, _ *pb.CredentialMigrationConflictsRequest) (*pb.CredentialMigrationConflictsResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	conflicts, err := s.credentialSvc.CredentialMigrationConflicts(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	resp := &pb.CredentialMigrationConflictsResponse{
		Conflicts: make([]*pb.CredentialMigrationConflict, 0, len(conflicts)),
	}
	for _, c := range conflicts {
		resp.Conflicts = append(resp.Conflicts, &pb.CredentialMigrationConflict{
			Name: c.Name, Value: c.Value, Versions: c.Versions, Policy: c.Policy,
		})
	}
	return resp, nil
}

// CredentialResolveMigrationConflict settles one migration conflict by
// import or discard.
func (s *qrdbServiceServer) CredentialResolveMigrationConflict(ctx context.Context, req *pb.CredentialResolveMigrationConflictRequest) (*emptypb.Empty, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	how := credentials.MigrationResolution(req.GetResolution())
	if err := s.credentialSvc.CredentialResolveMigrationConflict(ctx, req.GetName(), how); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialRetrieveVersion returns the stored credential value for a
// specific version. version == 0 selects the current version.
func (s *qrdbServiceServer) CredentialRetrieveVersion(ctx context.Context, req *pb.CredentialRetrieveVersionRequest) (*pb.CredentialRetrieveVersionResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	buf, err := s.credentialSvc.CredentialRetrieveVersionBuffer(ctx, req.GetName(), req.GetVersion())
	if err != nil {
		return nil, mapServiceError(err)
	}
	// The response message is the wire DTO: the one boundary where the value
	// leaves protected memory. gRPC marshals it after this handler returns, so
	// the slice cannot be wiped here.
	//secure:unwiped the bytes field of the returned response message, which grpc-go marshals after this handler returns
	value, err := service.CredentialWireValue(buf)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.CredentialRetrieveVersionResponse{
		Value: value,
	}, nil
}

// CredentialListVersions returns the version history (current + all
// non-expired grace versions) for a credential. Values are never returned.
func (s *qrdbServiceServer) CredentialListVersions(ctx context.Context, req *pb.CredentialListVersionsRequest) (*pb.CredentialListVersionsResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	versions, err := s.credentialSvc.CredentialListVersions(ctx, req.GetName())
	if err != nil {
		return nil, mapServiceError(err)
	}
	pbVersions := make([]*pb.CredentialVersionInfo, 0, len(versions))
	for _, v := range versions {
		var createdAtUnix int64
		if !v.CreatedAt.IsZero() {
			createdAtUnix = v.CreatedAt.Unix()
		}
		var graceUntilUnix int64
		if !v.GraceUntil.IsZero() {
			graceUntilUnix = v.GraceUntil.Unix()
		}
		pbVersions = append(pbVersions, &pb.CredentialVersionInfo{
			Version:        v.Version,
			IsCurrent:      v.IsCurrent,
			CreatedAtUnix:  createdAtUnix,
			GraceUntilUnix: graceUntilUnix,
		})
	}
	return &pb.CredentialListVersionsResponse{
		Name:     req.GetName(),
		Versions: pbVersions,
	}, nil
}

// CredentialGCExpired reaps any historical versions whose grace period has
// elapsed and returns the count reaped.
func (s *qrdbServiceServer) CredentialGCExpired(ctx context.Context, req *pb.CredentialGCRequest) (*pb.CredentialGCResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	reaped, err := s.credentialSvc.CredentialGCExpired(ctx, req.GetName())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.CredentialGCResponse{
		Reaped: int32(reaped),
	}, nil
}

// CredentialStore persists a credential value under the given name.
func (s *qrdbServiceServer) CredentialStore(ctx context.Context, req *pb.CredentialStoreRequest) (*emptypb.Empty, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	if err := s.credentialSvc.CredentialStore(ctx, req.GetName(), req.GetValue()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialRetrieve returns the credential value for the given name.
func (s *qrdbServiceServer) CredentialRetrieve(ctx context.Context, req *pb.CredentialRetrieveRequest) (*pb.CredentialRetrieveResponse, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	buf, err := s.credentialSvc.CredentialRetrieveBuffer(ctx, req.GetName())
	if err != nil {
		return nil, mapServiceError(err)
	}
	// The response message is the wire DTO: the one boundary where the value
	// leaves protected memory. gRPC marshals it after this handler returns, so
	// the slice cannot be wiped here.
	//secure:unwiped the bytes field of the returned response message, which grpc-go marshals after this handler returns
	value, err := service.CredentialWireValue(buf)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.CredentialRetrieveResponse{Value: value}, nil
}
