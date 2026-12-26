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

// Package plugin is the Go SDK of the plugin contract. A plugin implements
// Plugin; Main runs it as an executable of its own, which speaks plugin.v1 to
// the host that started it.
//
// The contract itself is the manifest schema (package manifest) and the
// plugin.v1 protos (sdk/go/proto/plugin/v1). A plugin needs this package only
// if it is written in Go and wants to be.
package plugin

import (
	"context"
	"log/slog"

	"google.golang.org/grpc"
)

// ContractVersion is the version of the plugin contract this SDK is written
// to, SemVer without a leading v.
const ContractVersion = "1.0.0"

// Plugin is what a plugin author implements.
type Plugin interface {
	// Manifest returns the plugin's plugin.yaml, byte for byte.
	Manifest() []byte

	// Register declares everything the plugin serves and wants to be told
	// about. It runs once, before the host has accepted the plugin, so it
	// makes no call on Host.Client; that belongs in an OnStart function.
	Register(Host) error
}

// Host is the host as a plugin sees it.
//
// RegisterService and the On functions are for use inside Plugin.Register.
// Using one later ends the plugin with ErrRegistrationClosed.
type Host interface {
	// ServiceRegistrar takes the plugin's services: pass the Host to the
	// generated RegisterXServer function. The services registered are exactly
	// the ones the manifest names. Headers and trailers are not part of the
	// contract, so a handler cannot set them.
	grpc.ServiceRegistrar

	// Client is a connection to the platform's public API. Every call on it is
	// made under the plugin's own principal and grants. Pass it to the
	// generated NewXClient function.
	Client() grpc.ClientConnInterface

	// OnStart adds a function to run when the host has accepted the plugin.
	// The functions run in the order they were added, and the plugin takes
	// calls when all have returned. An error ends the plugin.
	OnStart(func(context.Context) error)

	// OnStop adds a function to run when the plugin has finished its last call.
	// The functions run in the reverse of the order they were added, and also
	// when the plugin ends early. The context ends with the time the host has
	// given the plugin.
	OnStop(func(context.Context) error)

	// OnHealth adds a function to run at each health check. The plugin is
	// serving when all return nil; the text of an error goes to the host. The
	// functions can run at the same time as themselves.
	OnHealth(func(context.Context) error)

	// Logger is the plugin's logger.
	Logger() *slog.Logger
}

// CallInfo says who makes a call. The host has authenticated the caller and
// authorized the method before the plugin sees the call.
type CallInfo struct {
	// Principal is the authenticated caller.
	Principal string
	// TenantID is the id of the tenant the call acts in.
	TenantID string
	// RequestID is the id the host's logs and audit records carry for the call.
	RequestID string
}

type callInfoKey struct{}

// CallInfoFromContext returns the CallInfo of the call a handler answers. It
// reports false for a context that is not one of a call.
func CallInfoFromContext(ctx context.Context) (CallInfo, bool) {
	info, ok := ctx.Value(callInfoKey{}).(CallInfo)
	return info, ok
}
