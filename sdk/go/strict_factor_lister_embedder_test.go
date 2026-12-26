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

package sdk_test

import (
	"context"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// The user auth-factor servicer an embedded node hands its composer asserts to
// sdk.StrictUserAuthFactorLister, so an embedder reaches the strict listing
// from sdk/go names alone.
func TestStrictUserAuthFactorLister_EmbeddedNodeServicer(t *testing.T) {
	ctx := context.Background()

	cfg := sdk.DefaultDaemonConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = "memory"
	cfg.Databases = []sdk.DaemonDatabaseConfig{{Name: "default", Backend: "memory"}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Storage.VolumePools = []sdk.DaemonVolumePoolConfig{{Name: "default", Path: t.TempDir()}}
	n, err := node.NewStandaloneNode(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })

	var svc sdk.UserAuthFactorServicer = n.UserAuthFactorService()
	if svc == nil {
		t.Fatal("the embedded node published no user auth-factor service")
	}
	if _, ok := svc.(sdk.StrictUserAuthFactorLister); !ok {
		t.Fatalf("%T does not implement sdk.StrictUserAuthFactorLister", svc)
	}
}
