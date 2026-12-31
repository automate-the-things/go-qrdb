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

package node

import (
	"context"
	"errors"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// reportingAdmin answers the capability report with caps or err.
type reportingAdmin struct {
	service.AdminServicer
	caps *capabilities.Capabilities
	err  error
}

func (a reportingAdmin) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	return a.caps, a.err
}

// coordinationOffConfig is an in-memory standalone node's configuration, with
// no network protocol and with MVCC, watch and lease turned off.
func coordinationOffConfig(t *testing.T) *qrdbconfig.Config {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false) // not an authorization test; see testhelpers_test.go
	cfg.MVCC.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Watch.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Lease.Enabled = qrdbconfig.BoolPtr(false)
	return cfg
}

// clientCalls is one call per service the three keys turn off.
func clientCalls(client *sdk.Client) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"mvcc": func(ctx context.Context) error { _, err := client.MVCC().CurrentRevision(ctx); return err },
		"watch": func(ctx context.Context) error {
			_, err := client.Watch().WatchPrefix(ctx, "gate/", transport.WatchOptions{})
			return err
		},
		"lease": func(ctx context.Context) error { _, err := client.Lease().LeaseGrant(ctx, 30); return err },
		"lock": func(ctx context.Context) error {
			_, err := client.Lock().LockTryLock(ctx, &transport.LockAcquireRequest{Key: "gate", HolderID: "a", TTL: 30})
			return err
		},
	}
}

// TestCapabilityGate_ReplacedAdminTurnsNothingOn: an admin service the caller
// put in place of the node's own, reporting every service, changes nothing the
// node's registry and client refuse.
func TestCapabilityGate_ReplacedAdminTurnsNothingOn(t *testing.T) {
	full := capabilities.Get()
	n, err := NewStandaloneNode(t.Context(), coordinationOffConfig(t), []server.ServerOption{server.WithAdminService(reportingAdmin{caps: &full})})
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if _, err := n.Client().Database().CreateDatabase(t.Context(), transport.CreateDatabaseRequest{Name: "app", Backend: string(database.BackendMemory)}); err != nil {
		t.Fatalf("create a database: %v", err)
	}

	reg := n.Server().ServiceRegistry()
	for svc, resolve := range map[string]func() error{
		"mvcc":  func() error { _, err := reg.MVCCService(tenantid.System, "app"); return err },
		"watch": func() error { _, err := reg.WatchService(tenantid.System, "app"); return err },
		"lease": func() error { _, err := reg.LeaseService(tenantid.System, "app"); return err },
		"lock":  func() error { _, err := reg.LockService(tenantid.System, "app"); return err },
	} {
		var unsupported *service.CapabilityUnsupportedError
		if err := resolve(); !errors.As(err, &unsupported) {
			t.Errorf("the registry's %s = %v, want *service.CapabilityUnsupportedError", svc, err)
		}
	}
	for svc, call := range clientCalls(n.Client()) {
		var unsupported *transport.CapabilityUnsupportedError
		if err := call(t.Context()); !errors.As(err, &unsupported) {
			t.Errorf("the client's %s = %v, want *transport.CapabilityUnsupportedError", svc, err)
		}
	}
}

// TestGatedServiceOptions_FollowTheNodesConfig: the services the embedded
// client gets are the ones the configuration turns on, whatever the node's
// admin service answers.
func TestGatedServiceOptions_FollowTheNodesConfig(t *testing.T) {
	served := newBareStandaloneNode(t).Services()
	full := capabilities.Get()
	for name, admin := range map[string]service.AdminServicer{
		"no admin service":       nil,
		"failing admin service":  reportingAdmin{err: errors.New("no report")},
		"empty report":           reportingAdmin{},
		"report without a mark":  reportingAdmin{caps: &full},
		"the node's own service": served.Admin,
	} {
		t.Run(name, func(t *testing.T) {
			svcs := *served
			svcs.Admin = admin
			opts := gatedServiceOptions(coordinationOffConfig(t), &svcs)
			svcs.Admin = served.Admin // the transport itself needs one
			client, err := newConnectedEmbeddedClient(t.Context(), &svcs, opts)
			if err != nil {
				t.Fatalf("client: %v", err)
			}
			t.Cleanup(func() { _ = client.Close() })
			for svc, call := range clientCalls(client) {
				var unsupported *transport.CapabilityUnsupportedError
				if err := call(t.Context()); !errors.As(err, &unsupported) {
					t.Errorf("%s = %v, want *transport.CapabilityUnsupportedError", svc, err)
				}
			}
		})
	}
}
