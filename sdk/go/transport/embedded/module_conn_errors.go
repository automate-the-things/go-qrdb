// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embedded

import (
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// DuplicateModuleMethodError reports a gRPC method registered twice by the
// modules of one ModuleConn.
type DuplicateModuleMethodError struct {
	// Module is the module whose registration was the second one.
	Module string
	// Method is the full gRPC method name.
	Method string
}

// Error names the module and the method.
func (e *DuplicateModuleMethodError) Error() string {
	return "embedded: module " + e.Module + " registers " + e.Method + ", which is already registered"
}

// PublicSOModuleMethodError reports a method its module declares public while
// its permission needs Security Officer authorization.
type PublicSOModuleMethodError struct {
	// Module is the declaring module.
	Module string
	// Method is the full gRPC method name.
	Method string
	// Permission is the permission of the method's proto option.
	Permission permission.Permission
}

// Error names the module, the method and the permission.
func (e *PublicSOModuleMethodError) Error() string {
	return "embedded: module " + e.Module + " declares " + e.Method + " public, but its permission " +
		string(e.Permission) + " requires Security Officer authorization"
}

// moduleCallError is a refused or cut-off in-process call: the gRPC status a
// listener answers with, over the typed error that caused it.
type moduleCallError struct {
	st    *status.Status
	cause error
}

func (e *moduleCallError) Error() string { return e.st.Err().Error() }

// GRPCStatus makes status.Code and status.FromError read the status.
func (e *moduleCallError) GRPCStatus() *status.Status { return e.st }

func (e *moduleCallError) Unwrap() error { return e.cause }

// refusalError gives the refusal of a call the status a gRPC listener answers
// it with. An error of the authentication chain nothing classifies is
// Unauthenticated, as there.
func refusalError(err error) error { return withStatus(err, codes.Unauthenticated) }

// cutOffError is refusalError for a call refused, or a stream ended, by a seal, where
// an unclassified error means the node cannot serve it now.
func cutOffError(err error) error { return withStatus(err, codes.Unavailable) }

func withStatus(err error, fallback codes.Code) error {
	var (
		closed      *transport.ClosedError
		sealed      *BarrierSealedError
		sealRecord  *clusterseal.SealedError
		sealedScope *service.BarrierSealedError
		unconfirmed *clusterseal.SealStateUnconfirmedError
		awaiting    *authmw.AwaitingAdminCredentialError
	)
	st := status.New(codes.Unavailable, err.Error())
	switch {
	case errors.As(err, &closed), errors.As(err, &unconfirmed):
	case errors.As(err, &sealed), errors.As(err, &sealRecord), errors.As(err, &sealedScope):
		st = status.New(codes.Unavailable, sealedwindow.SealedMessage)
		// WithDetails fails only for an OK status or a detail that cannot be
		// marshalled, and this is neither.
		if detailed, derr := st.WithDetails(&errdetails.ErrorInfo{Domain: sealedwindow.ErrorDomain, Reason: sealedwindow.ReasonSealed}); derr == nil {
			st = detailed
		}
	case errors.As(err, &awaiting):
		st = status.Convert(authmw.GRPCError(err, codes.Unavailable))
	default:
		st = status.Convert(authmw.GRPCError(err, fallback))
	}
	return &moduleCallError{st: st, cause: err}
}
