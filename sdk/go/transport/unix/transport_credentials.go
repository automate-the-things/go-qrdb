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
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion. The Unix transport satisfies the full
// CredentialClient surface (3 legacy + 5 versioned-rotation methods); zero
// NotImplementedError returns are permitted by platform CLAUDE.md.
var _ transport.CredentialClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// CredentialClient implementation
//
// All eight methods are thin gRPC-over-UDS wrappers around the protobuf
// CredentialXxx RPCs on the QRDBService. Server-side handlers live in
// pkg/api/grpc/service_credentials.go and delegate to
// service.CredentialServicer (which the Unix server wires via
// WithCredentialService -> WithRegisterCredentialService).
// ---------------------------------------------------------------------------

// CredentialSubmit submits a named credential value via the
// QRDBService/CredentialSubmit RPC over the Unix socket.
func (t *Transport) CredentialSubmit(ctx context.Context, req *transport.CredentialSubmitRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if req == nil {
		return &transport.RequestError{Method: "CredentialSubmit", Err: &transport.NilRequestError{}}
	}

	_, err := t.client.CredentialSubmit(ctx, &pb.CredentialSubmitRequest{
		Name:  req.Name,
		Value: req.Value,
	})
	if err != nil {
		return mapGRPCError("CredentialSubmit", err)
	}
	return nil
}

// CredentialStrategy returns the active credential management strategy
// via the QRDBService/CredentialStrategy RPC over the Unix socket.
func (t *Transport) CredentialStrategy(ctx context.Context) (*transport.CredentialStrategyResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.CredentialStrategy(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, mapGRPCError("CredentialStrategy", err)
	}
	return &transport.CredentialStrategyResponse{Strategy: resp.GetStrategy()}, nil
}

// CredentialDelete removes a named credential and its non-current
// historical versions via the QRDBService/CredentialDelete RPC over the
// Unix socket.
func (t *Transport) CredentialDelete(ctx context.Context, name string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if name == "" {
		return &transport.RequestError{Method: "CredentialDelete", Err: &transport.NilRequestError{}}
	}

	_, err := t.client.CredentialDelete(ctx, &pb.CredentialDeleteRequest{Name: name})
	if err != nil {
		return mapGRPCError("CredentialDelete", err)
	}
	return nil
}

// CredentialList returns the names of every stored credential via the
// QRDBService/CredentialList RPC over the Unix socket. Values are never
// returned by enumeration.
func (t *Transport) CredentialList(ctx context.Context, req *transport.CredentialListRequest) (*transport.CredentialListResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialList", Err: &transport.NilRequestError{}}
	}

	resp, err := t.client.CredentialList(ctx, &pb.CredentialListRequest{})
	if err != nil {
		return nil, mapGRPCError("CredentialList", err)
	}
	names := resp.GetNames()
	if names == nil {
		names = []string{}
	}
	return &transport.CredentialListResponse{Names: names}, nil
}

// CredentialRotate atomically replaces the current value of a credential
// via the QRDBService/CredentialRotate RPC over the Unix socket. When
// GracePeriodSeconds > 0 the previous version remains retrievable for
// the specified duration.
func (t *Transport) CredentialRotate(ctx context.Context, req *transport.CredentialRotateRequest) (*transport.CredentialRotateResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialRotate", Err: &transport.NilRequestError{}}
	}

	resp, err := t.client.CredentialRotate(ctx, &pb.CredentialRotateRequest{
		Name:               req.Name,
		NewValue:           req.NewValue,
		GracePeriodSeconds: req.GracePeriodSeconds,
	})
	if err != nil {
		return nil, mapGRPCError("CredentialRotate", err)
	}
	return &transport.CredentialRotateResponse{
		Name:            resp.GetName(),
		PreviousVersion: resp.GetPreviousVersion(),
		NewVersion:      resp.GetNewVersion(),
		GraceUntilUnix:  resp.GetGraceUntilUnix(),
	}, nil
}

// CredentialSetRotationPolicy sets a credential's scheduled rotation policy.
func (t *Transport) CredentialSetRotationPolicy(ctx context.Context, req *transport.CredentialSetRotationPolicyRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if req == nil {
		return &transport.RequestError{Method: "CredentialSetRotationPolicy", Err: &transport.NilRequestError{}}
	}

	if err := transport.CheckRetainVersions(req.RetainVersions); err != nil {
		return &transport.RequestError{Method: "CredentialSetRotationPolicy", Err: err}
	}
	_, err := t.client.CredentialSetRotationPolicy(ctx, &pb.CredentialSetRotationPolicyRequest{
		Name:           req.Name,
		Enabled:        req.Enabled,
		Interval:       req.Interval,
		RetainVersions: int32(req.RetainVersions), //nolint:gosec // range-checked above
	})
	if err != nil {
		return mapGRPCError("CredentialSetRotationPolicy", err)
	}
	return nil
}

// CredentialRotationPolicy reads a credential's scheduled rotation policy.
func (t *Transport) CredentialRotationPolicy(ctx context.Context, name string) (*transport.CredentialRotationPolicyResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.CredentialRotationPolicy(ctx, &pb.CredentialRotationPolicyRequest{Name: name})
	if err != nil {
		return nil, mapGRPCError("CredentialRotationPolicy", err)
	}
	return &transport.CredentialRotationPolicyResponse{
		Name:           resp.GetName(),
		Enabled:        resp.GetEnabled(),
		Interval:       resp.GetInterval(),
		RetainVersions: int(resp.GetRetainVersions()),
		NextRotation:   resp.GetNextRotation(),
	}, nil
}

// CredentialMigrationConflicts lists the credentials whose node-local copy
// differs from the replicated record.
func (t *Transport) CredentialMigrationConflicts(ctx context.Context) (*transport.CredentialMigrationConflictsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.CredentialMigrationConflicts(ctx, &pb.CredentialMigrationConflictsRequest{})
	if err != nil {
		return nil, mapGRPCError("CredentialMigrationConflicts", err)
	}
	out := &transport.CredentialMigrationConflictsResponse{
		Conflicts: make([]transport.CredentialMigrationConflict, 0, len(resp.GetConflicts())),
	}
	for _, c := range resp.GetConflicts() {
		out.Conflicts = append(out.Conflicts, transport.CredentialMigrationConflict{
			Name: c.GetName(), Value: c.GetValue(), Versions: c.GetVersions(), Policy: c.GetPolicy(),
		})
	}
	return out, nil
}

// CredentialResolveMigrationConflict settles one migration conflict by
// import or discard.
func (t *Transport) CredentialResolveMigrationConflict(ctx context.Context, req *transport.CredentialResolveMigrationConflictRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if req == nil {
		return &transport.RequestError{Method: "CredentialResolveMigrationConflict", Err: &transport.NilRequestError{}}
	}

	_, err := t.client.CredentialResolveMigrationConflict(ctx, &pb.CredentialResolveMigrationConflictRequest{
		Name:       req.Name,
		Resolution: req.Resolution,
	})
	if err != nil {
		return mapGRPCError("CredentialResolveMigrationConflict", err)
	}
	return nil
}

// CredentialListVersions returns the version history (current + grace)
// for a credential via the QRDBService/CredentialListVersions RPC over
// the Unix socket. Each returned entry is metadata-only; values are
// never included.
func (t *Transport) CredentialListVersions(ctx context.Context, req *transport.CredentialListVersionsRequest) (*transport.CredentialListVersionsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialListVersions", Err: &transport.NilRequestError{}}
	}

	resp, err := t.client.CredentialListVersions(ctx, &pb.CredentialListVersionsRequest{Name: req.Name})
	if err != nil {
		return nil, mapGRPCError("CredentialListVersions", err)
	}

	versions := make([]transport.CredentialVersionInfo, 0, len(resp.GetVersions()))
	for _, v := range resp.GetVersions() {
		versions = append(versions, transport.CredentialVersionInfo{
			Version:        v.GetVersion(),
			IsCurrent:      v.GetIsCurrent(),
			CreatedAtUnix:  v.GetCreatedAtUnix(),
			GraceUntilUnix: v.GetGraceUntilUnix(),
		})
	}
	return &transport.CredentialListVersionsResponse{
		Name:     resp.GetName(),
		Versions: versions,
	}, nil
}

// CredentialGCExpired reaps historical versions whose grace period has
// elapsed via the QRDBService/CredentialGCExpired RPC over the Unix
// socket. Returns the count of versions reaped.
func (t *Transport) CredentialGCExpired(ctx context.Context, req *transport.CredentialGCRequest) (*transport.CredentialGCResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialGCExpired", Err: &transport.NilRequestError{}}
	}

	resp, err := t.client.CredentialGCExpired(ctx, &pb.CredentialGCRequest{Name: req.Name})
	if err != nil {
		return nil, mapGRPCError("CredentialGCExpired", err)
	}
	return &transport.CredentialGCResponse{Reaped: int(resp.GetReaped())}, nil
}

// CredentialStore persists a credential value via the CredentialStore RPC.
func (t *Transport) CredentialStore(ctx context.Context, name string, value []byte) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if _, err := t.client.CredentialStore(ctx, &pb.CredentialStoreRequest{Name: name, Value: value}); err != nil {
		return mapGRPCError("CredentialStore", err)
	}
	return nil
}

// CredentialRetrieveBuffer returns the credential value for name in protected
// memory. The gRPC response is the wire DTO; it is moved into a buffer and the
// decoded slice wiped.
func (t *Transport) CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.CredentialRetrieve(ctx, &pb.CredentialRetrieveRequest{Name: name})
	if err != nil {
		return nil, mapGRPCError("CredentialRetrieve", err)
	}
	return transport.BufferFromWire(resp.GetValue())
}

// CredentialRetrieveVersionBuffer returns the stored value for a specific
// version in protected memory. The gRPC response is the wire DTO; it is moved
// into a buffer and the decoded slice wiped.
func (t *Transport) CredentialRetrieveVersionBuffer(ctx context.Context, req *transport.CredentialRetrieveVersionRequest) (*secure.Buffer, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialRetrieveVersion", Err: &transport.NilRequestError{}}
	}
	resp, err := t.client.CredentialRetrieveVersion(ctx, &pb.CredentialRetrieveVersionRequest{
		Name:    req.Name,
		Version: req.Version,
	})
	if err != nil {
		return nil, mapGRPCError("CredentialRetrieveVersion", err)
	}
	return transport.BufferFromWire(resp.GetValue())
}
