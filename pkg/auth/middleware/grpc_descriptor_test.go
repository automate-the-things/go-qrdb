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
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

// exclusionService is the full name of the service registerExclusionService
// registers.
const exclusionService = "exclusiontest.v1.Service"

// exclusionMethods are its methods with the (qrdb.v1.exclude) value each
// carries; nil is a method without the option.
var exclusionMethods = map[string]*qrdbv1.Exclusion{
	"Plain":    nil,
	"Excluded": {Transports: []string{"rest", "mcp"}, Reason: "a bidirectional stream"},
	"EveryTransport": {
		Transports: []string{"grpc", "unix", "rest", "quic", "mcp", "embedded"},
		Reason:     "internal",
	},
	"EmptyReason":      {Transports: []string{"rest"}},
	"BlankReason":      {Transports: []string{"rest"}, Reason: " \t\n"},
	"NoTransport":      {Reason: "a reason"},
	"UnknownTransport": {Transports: []string{"rest", "carrier-pigeon"}, Reason: "a reason"},
	"WrongCase":        {Transports: []string{"REST"}, Reason: "a reason"},
	"EmptyValue":       {},
}

// registerExclusionService puts exclusionMethods into the global protobuf
// registry, once per test binary: the registry refuses a second registration.
// Every method carries the kv:get permission. The file goes through its wire
// form, as the descriptor of a generated file does.
var registerExclusionService = sync.OnceValue(func() error {
	service := &descriptorpb.ServiceDescriptorProto{Name: proto.String("Service")}
	for name, exclusion := range exclusionMethods {
		opts := &descriptorpb.MethodOptions{}
		proto.SetExtension(opts, qrdbv1.E_Permission, string(permission.KVGet))
		if exclusion != nil {
			proto.SetExtension(opts, qrdbv1.E_Exclude, exclusion)
		}
		service.Method = append(service.Method, &descriptorpb.MethodDescriptorProto{
			Name:       proto.String(name),
			InputType:  proto.String(".exclusiontest.v1.Empty"),
			OutputType: proto.String(".exclusiontest.v1.Empty"),
			Options:    opts,
		})
	}
	raw, err := proto.Marshal(&descriptorpb.FileDescriptorProto{
		Name:        proto.String("exclusiontest/v1/service.proto"),
		Package:     proto.String("exclusiontest.v1"),
		Syntax:      proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Empty")}},
		Service:     []*descriptorpb.ServiceDescriptorProto{service},
	})
	if err != nil {
		return err
	}
	file := &descriptorpb.FileDescriptorProto{}
	if err := proto.Unmarshal(raw, file); err != nil {
		return err
	}
	fd, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	if err != nil {
		return err
	}
	return protoregistry.GlobalFiles.RegisterFile(fd)
})

// exclusionMethod returns the full gRPC name of a method of the registered
// test service.
func exclusionMethod(t *testing.T, name string) string {
	t.Helper()
	if err := registerExclusionService(); err != nil {
		t.Fatalf("register the test service: %v", err)
	}
	return "/" + exclusionService + "/" + name
}

// requireExclusionRefused asserts that the option on method is an error that
// names the method and detail, and that nothing of it is returned.
func requireExclusionRefused(t *testing.T, method, detail string) {
	t.Helper()
	transports, reason, err := LookupExclusion(method)
	var optErr *exclusionOptionError
	if !errors.As(err, &optErr) {
		t.Fatalf("LookupExclusion(%q) error = %v, want *exclusionOptionError", method, err)
	}
	if !strings.Contains(err.Error(), method) || !strings.Contains(err.Error(), detail) {
		t.Errorf("error %q does not name %q and %q", err, method, detail)
	}
	if transports != nil || reason != "" {
		t.Errorf("LookupExclusion(%q) = %v, %q with an error, want nothing", method, transports, reason)
	}
}

func TestLookupExclusion_TransportsAndReason(t *testing.T) {
	tests := []struct {
		method     string
		transports []Transport
		reason     string
	}{
		{"Excluded", []Transport{TransportREST, TransportMCP}, "a bidirectional stream"},
		{
			"EveryTransport",
			[]Transport{TransportGRPC, TransportUnix, TransportREST, TransportQUIC, TransportMCP, TransportEmbedded},
			"internal",
		},
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			transports, reason, err := LookupExclusion(exclusionMethod(t, tt.method))
			if err != nil {
				t.Fatalf("LookupExclusion: %v", err)
			}
			if !slices.Equal(transports, tt.transports) || reason != tt.reason {
				t.Errorf("LookupExclusion = %v, %q, want %v, %q", transports, reason, tt.transports, tt.reason)
			}
		})
	}
}

func TestLookupExclusion_EmptyReasonRefused(t *testing.T) {
	for _, name := range []string{"EmptyReason", "BlankReason", "EmptyValue"} {
		t.Run(name, func(t *testing.T) {
			requireExclusionRefused(t, exclusionMethod(t, name), "the reason is empty")
		})
	}
}

func TestLookupExclusion_UnknownTransportRefused(t *testing.T) {
	requireExclusionRefused(t, exclusionMethod(t, "UnknownTransport"), `unknown transport "carrier-pigeon"`)
	requireExclusionRefused(t, exclusionMethod(t, "WrongCase"), `unknown transport "REST"`)
}

func TestLookupExclusion_NoTransportRefused(t *testing.T) {
	requireExclusionRefused(t, exclusionMethod(t, "NoTransport"), "no transport is named")
}

// TestLookupExclusion_WithoutOptionNotExcluded covers a method without the
// option, and names that resolve to no method at all.
func TestLookupExclusion_WithoutOptionNotExcluded(t *testing.T) {
	for _, method := range []string{
		exclusionMethod(t, "Plain"),
		exclusionMethod(t, "NoSuchMethod"),
		"/" + exclusionService,
		"/exclusiontest.v1.Empty",
		"",
	} {
		transports, reason, err := LookupExclusion(method)
		if transports != nil || reason != "" || err != nil {
			t.Errorf("LookupExclusion(%q) = %v, %q, %v, want no exclusion", method, transports, reason, err)
		}
	}
}

// TestLookupExclusion_PermissionUnchanged pins that the option, valid or not,
// leaves the permission a method needs as its permission option declares it.
func TestLookupExclusion_PermissionUnchanged(t *testing.T) {
	for name := range exclusionMethods {
		if perm, ok := LookupGRPCFromDescriptor(exclusionMethod(t, name)); !ok || perm != permission.KVGet {
			t.Errorf("LookupGRPCFromDescriptor(%s) = %q, %v, want %q", name, perm, ok, permission.KVGet)
		}
	}
}
