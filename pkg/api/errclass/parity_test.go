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

package errclass_test

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// wrapped hides a sample behind one layer of wrapping, as every handler does,
// and gives it an Error method that cannot dereference a zero value's nil
// cause.
type wrapped struct{ inner error }

func (w wrapped) Error() string { return "wrapped sample" }
func (w wrapped) Unwrap() error { return w.inner }

// answers is what every wire transport says about one error, each read from
// that transport's REAL mapping — the function its handlers call — and never
// from a recording of it (go-qrdb#462). The unix socket serves the gRPC
// services and so answers gRPC's code; the embedded transport returns the
// typed error itself and has nothing to render.
type answers struct {
	rest int
	grpc codes.Code
	quic uint16
	mcp  int
}

func answer(err error) answers {
	return answers{
		rest: rest.ServiceErrorStatus(err),
		grpc: grpcapi.ServiceErrorCode(err),
		quic: quic.ServiceErrorStatus(err),
		mcp:  int(mcp.ServiceErrorCode(err)),
	}
}

// restStatusesByGRPCCode is the one piece of this test that is recorded
// rather than driven: which HTTP statuses MEAN each gRPC code. It is a
// relation between two public vocabularies, not an answer about any error, so
// no change to either transport's mapping can make it stale. FailedPrecondition
// and ResourceExhausted have several HTTP spellings because HTTP draws
// distinctions a client acts on (410 vs 412 vs 422, 413 vs 429) that gRPC does
// not; Canceled and DataLoss have none of their own and answer 500.
var restStatusesByGRPCCode = map[codes.Code][]int{
	codes.InvalidArgument:    {http.StatusBadRequest},
	codes.NotFound:           {http.StatusNotFound},
	codes.AlreadyExists:      {http.StatusConflict},
	codes.Aborted:            {http.StatusConflict},
	codes.FailedPrecondition: {http.StatusConflict, http.StatusGone, http.StatusPreconditionFailed, http.StatusUnprocessableEntity},
	codes.PermissionDenied:   {http.StatusForbidden},
	codes.Unauthenticated:    {http.StatusUnauthorized},
	codes.ResourceExhausted:  {http.StatusTooManyRequests, http.StatusRequestEntityTooLarge},
	codes.OutOfRange:         {http.StatusRequestedRangeNotSatisfiable},
	codes.Unimplemented:      {http.StatusNotImplemented},
	codes.Unavailable:        {http.StatusServiceUnavailable},
	codes.Canceled:           {http.StatusInternalServerError},
	codes.DataLoss:           {http.StatusInternalServerError},
	codes.Internal:           {http.StatusInternalServerError},
	codes.DeadlineExceeded:   {http.StatusGatewayTimeout},
}

// TestEveryTransportAgreesOnEveryCondition is the cross-transport parity test
// (go-qrdb#557). For every sample of every row of the classification table it
// asks each transport what it would answer, and fails when:
//
//   - QUIC's status is not the one QUIC gives gRPC's code (driven through
//     QUIC's own module-status path, which translates a gRPC status);
//   - MCP's code is not the one MCP gives gRPC's code (the same way);
//   - REST's status does not mean gRPC's code;
//   - two errors of the same class get different answers on any transport.
//
// A transport that answers any condition from its own clause instead of the
// table — the way three ladders drifted apart before — fails here, whichever
// side moved.
func TestEveryTransportAgreesOnEveryCondition(t *testing.T) {
	conditions := errclass.Conditions()
	if len(conditions) < 200 {
		t.Fatalf("only %d conditions: an empty loop reports success", len(conditions))
	}
	byClass := make(map[errclass.Class]answers)
	for _, c := range conditions {
		got := answer(wrapped{c.Sample})
		assertAgree(t, c.Row, got)
		if first, seen := byClass[c.Want]; seen && first != got {
			t.Errorf("%s: class %s answered %+v here and %+v for another row", c.Row, c.Want, got, first)
		}
		byClass[c.Want] = got
	}
}

// TestTransportLocalErrorsAgree drives each transport's own Classed refusals
// through every transport. Each type must declare EXACTLY the class listed
// here — a refusal that drifted to another class that also happens to agree
// across transports would otherwise pass — and every transport must render
// that class consistently.
func TestTransportLocalErrorsAgree(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want errclass.Class
	}{
		{"rest.ServiceNotImplementedError", &rest.ServiceNotImplementedError{Service: "mvcc"}, errclass.Unimplemented},
		{"rest.RequestTooLargeError", &rest.RequestTooLargeError{Limit: 1}, errclass.TooLarge},
		{"rest.PayloadTooLargeError", &rest.PayloadTooLargeError{Size: 2, Limit: 1}, errclass.TooLarge},
		{"rest.KeyTooLargeError", &rest.KeyTooLargeError{Size: 2, Limit: 1}, errclass.TooLarge},
		{"grpc.ServiceNotConfiguredError", &grpcapi.ServiceNotConfiguredError{Service: "backup"}, errclass.Unimplemented},
		{"grpc.CeremonyCANotConfiguredError", &grpcapi.CeremonyCANotConfiguredError{}, errclass.Unimplemented},
		{"grpc.MetadataUnmarshalError", &grpcapi.MetadataUnmarshalError{Err: http.ErrBodyNotAllowed}, errclass.InvalidArgument},
		{"grpc.MetadataMarshalError", &grpcapi.MetadataMarshalError{Err: http.ErrBodyNotAllowed}, errclass.Internal},
		{"grpc.VectorIDParseError", &grpcapi.VectorIDParseError{ID: "x", Err: http.ErrBodyNotAllowed}, errclass.InvalidArgument},
		{"grpc.TTLParseError", &grpcapi.TTLParseError{Value: "x", Err: http.ErrBodyNotAllowed}, errclass.InvalidArgument},
		{"grpc.DocumentUnmarshalError", &grpcapi.DocumentUnmarshalError{Err: http.ErrBodyNotAllowed}, errclass.InvalidArgument},
		{"grpc.DocumentMarshalError", &grpcapi.DocumentMarshalError{Err: http.ErrBodyNotAllowed}, errclass.Internal},
		{"grpc.SignatureDecodeError", &grpcapi.SignatureDecodeError{Err: http.ErrBodyNotAllowed}, errclass.InvalidArgument},
		{"grpc.TimestampParseError", &grpcapi.TimestampParseError{Field: "from_rfc3339", Value: "x", Err: http.ErrBodyNotAllowed}, errclass.InvalidArgument},
		{"quic.ServiceNotConfiguredError", &quic.ServiceNotConfiguredError{Service: "backup"}, errclass.Unimplemented},
		{"quic.CeremonyCANotConfiguredError", &quic.CeremonyCANotConfiguredError{}, errclass.Unimplemented},
		{"quic.InvalidArgumentError", &quic.InvalidArgumentError{Reason: "x"}, errclass.InvalidArgument},
		{"quic.UnmarshalError", &quic.UnmarshalError{Err: http.ErrBodyNotAllowed}, errclass.InvalidArgument},
		{"backend.ClusterOperationError", &backend.ClusterOperationError{Op: "AddNode"}, errclass.Unimplemented},
		{"service.MembershipError wrapping a standalone refusal", &service.MembershipError{Err: &backend.ClusterOperationError{Op: "AddNode"}}, errclass.Unimplemented},
		{"service.SnapshotRequestError wrapping a standalone refusal", &service.SnapshotRequestError{Err: &backend.ClusterOperationError{Op: "RequestSnapshot"}}, errclass.Unimplemented},
		{"wire.UnknownArgumentError", &wire.UnknownArgumentError{Tool: "qrdb_database_create", Name: "engine"}, errclass.InvalidArgument},
		// BL2/N5: a *rbac.ResolveError wrapping a DEFINITIVE cause must render
		// the cause's own class on every transport, never the retryable
		// Unavailable a transient *rbac.ResolveError gets (authSamples,
		// pkg/api/errclass/table.go) -- see
		// TestClassify_ResolveErrorDefinitiveCausesAreNotUnavailable's doc
		// comment for why this case cannot live in authSamples itself.
		{"rbac.ResolveError wrapping a deleted or never-existent role", &rbac.ResolveError{Err: &role.RoleNotFoundError{ID: "deleted-role"}}, errclass.NotFound},
		{"rbac.ResolveError wrapping a malformed request", &rbac.ResolveError{Err: &role.ValidationError{Field: "id", Reason: "must not be empty"}}, errclass.InvalidArgument},
	} {
		if got := errclass.Classify(tc.err); got != tc.want {
			t.Errorf("%s declares class %s, want %s", tc.name, got, tc.want)
		}
		assertAgree(t, tc.name, answer(tc.err))
	}
}

// TestAuthRenderersAgreeWithTheTable: the auth middleware keeps its own
// renderers for its gates, which take a caller-chosen fallback. For every
// error it DOES classify, they must say what the table says.
func TestAuthRenderersAgreeWithTheTable(t *testing.T) {
	for _, c := range errclass.Conditions() {
		if c.Row != "middleware.ClassifyAuthError" {
			continue
		}
		s := wrapped{c.Sample}
		if got, want := authmw.HTTPStatus(s, 0), rest.ServiceErrorStatus(s); got != want {
			t.Errorf("%T: middleware.HTTPStatus = %d, REST = %d", c.Sample, got, want)
		}
		if got, want := status.Code(authmw.GRPCError(s, codes.Unknown)), grpcapi.ServiceErrorCode(s); got != want {
			t.Errorf("%T: middleware.GRPCError = %s, gRPC = %s", c.Sample, got, want)
		}
	}
}

func assertAgree(t *testing.T, row string, got answers) {
	t.Helper()
	viaGRPC := status.Error(got.grpc, "projected")
	if want := quic.ServiceErrorStatus(viaGRPC); got.quic != want {
		t.Errorf("%s: QUIC answers %d, but QUIC's status for gRPC %s is %d", row, got.quic, got.grpc, want)
	}
	if want := int(mcp.ServiceErrorCode(viaGRPC)); got.mcp != want {
		t.Errorf("%s: MCP answers %d, but MCP's code for gRPC %s is %d", row, got.mcp, got.grpc, want)
	}
	allowed, known := restStatusesByGRPCCode[got.grpc]
	if !known {
		t.Errorf("%s: gRPC answers %s, which no class renders", row, got.grpc)
		return
	}
	for _, s := range allowed {
		if got.rest == s {
			return
		}
	}
	t.Errorf("%s: REST answers %d, which does not mean gRPC's %s (allowed %v)", row, got.rest, got.grpc, allowed)
}

// TestRaftTimeoutIsUnavailableOnEveryTransport pins the answer itself, not
// only the agreement: a request Raft timed out reaches every wire transport as
// its retryable unavailable status, never as a server fault. REST answered 500
// for a proposal that timed out while a single-node cluster settled its first
// term.
func TestRaftTimeoutIsUnavailableOnEveryTransport(t *testing.T) {
	want := answers{
		rest: http.StatusServiceUnavailable,
		grpc: codes.Unavailable,
		quic: quicwire.StatusUnavailable,
		mcp:  int(wire.CodeUnavailable),
	}
	for name, err := range map[string]error{
		"propose": &service.ProposeError{Err: quicraft.ErrTimeout},
		"read":    &service.ReadError{Err: quicraft.ErrTimeout},
		"batch":   &service.BatchError{Err: quicraft.ErrTimeout},
		// A write already in the log when its leader stepped down.
		"maybe-applied propose": &service.ProposeError{Err: &quicraft.MaybeAppliedError{Err: &quicraft.NotLeaderError{ShardID: 1}}},
	} {
		if got := answer(wrapped{err}); got != want {
			t.Errorf("%s: answered %+v, want %+v", name, got, want)
		}
	}
}

// TestGroupLapsedClaimConflictIsAbortedOnEveryTransport pins that a conflict joined with its undo result answers like a bare conflict.
func TestGroupLapsedClaimConflictIsAbortedOnEveryTransport(t *testing.T) {
	want := answer(&group.GroupConflictError{ID: "g1"})
	if want.grpc != codes.Aborted {
		t.Fatalf("bare conflict answered gRPC %v, want %v", want.grpc, codes.Aborted)
	}
	for name, err := range map[string]error{
		"undo ok":     errors.Join(&group.GroupConflictError{ID: "g1"}, nil),
		"undo failed": errors.Join(&group.GroupConflictError{ID: "g1"}, errors.New("undo failed")),
	} {
		if got := answer(err); got != want {
			t.Errorf("%s: answered %+v, want %+v", name, got, want)
		}
		if got := answer(wrapped{err}); got != want {
			t.Errorf("wrapped %s: answered %+v, want %+v", name, got, want)
		}
	}
}

// TestShardPausedIsUnavailableOnEveryTransport: a request that meets a shard
// the seal paused answers Unavailable on REST, gRPC (and so the unix socket,
// which serves the gRPC services), QUIC and MCP, each read from the
// transport's own mapping.
func TestShardPausedIsUnavailableOnEveryTransport(t *testing.T) {
	want := answers{
		rest: http.StatusServiceUnavailable,
		grpc: codes.Unavailable,
		quic: quicwire.StatusUnavailable,
		mcp:  int(wire.CodeUnavailable),
	}
	for name, err := range map[string]error{
		"bare":    quicraft.ErrShardPaused,
		"propose": &service.ProposeError{Err: quicraft.ErrShardPaused},
		"read":    &service.ReadError{Err: quicraft.ErrShardPaused},
		"batch":   &service.BatchError{Err: quicraft.ErrShardPaused},
	} {
		if got := answer(wrapped{err}); got != want {
			t.Errorf("%s: answered %+v, want %+v", name, got, want)
		}
	}
}

// TestAccountNotActiveIsFailedPreconditionOnEveryTransport pins the refusal a
// LastAuth-only UpdateUser returns for an account that cannot authenticate:
// every transport answers it as FailedPrecondition, the same as the other
// account-state refusals, never as Internal (go-qrdb#1775).
func TestAccountNotActiveIsFailedPreconditionOnEveryTransport(t *testing.T) {
	want := answer(wrapped{&user.UserDisabledError{ID: 1}})
	if want.grpc != codes.FailedPrecondition {
		t.Fatalf("reference refusal answered %+v, want gRPC FailedPrecondition", want)
	}
	for _, lc := range []user.Lifecycle{user.LifecyclePending, user.LifecycleSuspended, user.LifecycleLocked, user.LifecycleDisabled} {
		err := fmt.Errorf("update user: %w", &user.AccountNotActiveError{ID: 7, Lifecycle: lc})
		got := answer(wrapped{err})
		if got != want {
			t.Errorf("%s: answered %+v, want %+v", lc, got, want)
		}
		assertAgree(t, "AccountNotActiveError/"+string(lc), got)
	}
}
