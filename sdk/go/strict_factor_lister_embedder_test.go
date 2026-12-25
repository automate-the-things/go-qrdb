// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
