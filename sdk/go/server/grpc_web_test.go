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

package server_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
)

// Compile-time: the SDK names are the server's declarations, not copies, so
// an embedder configures and recognizes gRPC-Web without importing pkg/*.
var (
	_ config.GRPCWebConfig                                 = sdkserver.GRPCWebConfig{}
	_ *config.ValidationError                              = (*sdk.DaemonConfigValidationError)(nil)
	_ error                                                = (*sdkserver.GRPCWebUnavailableError)(nil)
	_ error                                                = (*sdkserver.RESTGRPCWebRouteCollisionError)(nil)
	_ func(sdkserver.GRPCWebConfig) sdkserver.ServerOption = sdkserver.WithGRPCWeb
)

func TestSDK_GRPCWeb_ZeroConfigIsOff(t *testing.T) {
	if (sdkserver.GRPCWebConfig{}).Enabled {
		t.Error("the zero GRPCWebConfig is enabled")
	}
	if sdkserver.WithGRPCWeb(sdkserver.GRPCWebConfig{Enabled: true}) == nil {
		t.Error("WithGRPCWeb returned no option")
	}
}
