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

package middleware

import (
	"strconv"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

// grpcPermEntry is a memoized descriptor-lookup result for one gRPC full
// method name. found is false when the method has no (qrdb.v1.permission)
// option (or does not exist), which the interceptors treat as default-deny.
type grpcPermEntry struct {
	perm  permission.Permission
	found bool
}

// grpcPermCache memoizes LookupGRPCFromDescriptor results. The gRPC server
// only invokes interceptors for methods registered on it, so the cache is
// bounded by the registered method set (plus the health infrastructure
// methods) and lock-free reads keep the per-RPC hot path cheap.
var grpcPermCache sync.Map // string -> grpcPermEntry

// LookupGRPCFromDescriptor returns the permission required for a gRPC full
// method name (e.g. "/qrdb.v1.QRDBService/Put") by resolving the method
// descriptor in the global protobuf registry and reading its
// (qrdb.v1.permission) method option — the single, proto-declared source of
// truth for gRPC authorization. Returns an empty Permission and false when
// the method does not exist or carries no permission option; callers treat
// that as default-deny. The sentinel value "identity:gated" converts to
// permission.IdentityGated, preserving the handler-layer authorization
// short-circuit in authorize(). The sentinel value "identity:public"
// converts to permission.Public, documenting a method the interceptors
// already bypass entirely via RegisterPublicGRPCMethods before this lookup
// ever runs.
func LookupGRPCFromDescriptor(fullMethod string) (permission.Permission, bool) {
	if v, ok := grpcPermCache.Load(fullMethod); ok {
		e := v.(grpcPermEntry) //nolint:errcheck // type assertion on a value this container only ever holds
		return e.perm, e.found
	}
	e := resolveGRPCPermission(fullMethod)
	grpcPermCache.Store(fullMethod, e)
	return e.perm, e.found
}

// resolveGRPCPermission reads the (qrdb.v1.permission) option for
// LookupGRPCFromDescriptor, uncached.
func resolveGRPCPermission(fullMethod string) grpcPermEntry {
	opts := grpcMethodOptions(fullMethod)
	if opts == nil || !proto.HasExtension(opts, qrdbv1.E_Permission) {
		return grpcPermEntry{}
	}
	value, ok := proto.GetExtension(opts, qrdbv1.E_Permission).(string)
	if !ok || value == "" {
		return grpcPermEntry{}
	}
	return grpcPermEntry{perm: permission.Permission(value), found: true}
}

// grpcMethodOptions returns the options of a gRPC full method name from its
// descriptor in the global protobuf registry, or nil when the method does not
// exist or has none. The gRPC transport identifies methods as
// "/package.Service/Method" while the protobuf registry keys descriptors by
// full name "package.Service.Method", so the leading slash is stripped and
// the separator converted before lookup.
func grpcMethodOptions(fullMethod string) *descriptorpb.MethodOptions {
	name := strings.ReplaceAll(strings.TrimPrefix(fullMethod, "/"), "/", ".")
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil {
		return nil
	}
	md, ok := desc.(protoreflect.MethodDescriptor)
	if !ok {
		return nil
	}
	opts, ok := md.Options().(*descriptorpb.MethodOptions)
	if !ok {
		return nil
	}
	return opts
}

// exclusionOptionError reports a (qrdb.v1.exclude) method option that does not
// say which transports the method is left out of, or why.
type exclusionOptionError struct {
	method string
	detail string
}

// Error names the method and what is wrong with its option.
func (e *exclusionOptionError) Error() string {
	return "auth/middleware: (qrdb.v1.exclude) on " + e.method + ": " + e.detail
}

// LookupExclusion returns the transports a gRPC full method name (e.g.
// "/qrdb.v1.QRDBService/Put") declares it is left out of, and the reason, from
// the (qrdb.v1.exclude) method option of its descriptor in the global protobuf
// registry. A method that does not exist or carries no such option is not
// excluded: no transports, no reason and no error. An option that names no
// transport, names one that is not a Transport constant, or gives a blank
// reason is an error, and excludes the method from nothing.
//
// It only reads the declaration. The permission a method needs is
// LookupGRPCFromDescriptor's answer, whatever this returns.
func LookupExclusion(fullMethod string) (transports []Transport, reason string, err error) {
	opts := grpcMethodOptions(fullMethod)
	if opts == nil || !proto.HasExtension(opts, qrdbv1.E_Exclude) {
		return nil, "", nil
	}
	exclusion, ok := proto.GetExtension(opts, qrdbv1.E_Exclude).(*qrdbv1.Exclusion)
	if !ok {
		return nil, "", &exclusionOptionError{method: fullMethod, detail: "the value is not an Exclusion"}
	}
	if strings.TrimSpace(exclusion.GetReason()) == "" {
		return nil, "", &exclusionOptionError{method: fullMethod, detail: "the reason is empty"}
	}
	if len(exclusion.GetTransports()) == 0 {
		return nil, "", &exclusionOptionError{method: fullMethod, detail: "no transport is named"}
	}
	transports = make([]Transport, 0, len(exclusion.GetTransports()))
	for _, name := range exclusion.GetTransports() {
		switch t := Transport(name); t {
		case TransportGRPC, TransportUnix, TransportREST, TransportQUIC, TransportMCP, TransportEmbedded:
			transports = append(transports, t)
		default:
			return nil, "", &exclusionOptionError{method: fullMethod, detail: "unknown transport " + strconv.Quote(name)}
		}
	}
	return transports, exclusion.GetReason(), nil
}
