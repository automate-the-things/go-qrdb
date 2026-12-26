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

//go:build !integration

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

func newModuleNode(t *testing.T, cfg *qrdbconfig.Config, modules ...apimodule.ServiceModule) *Node {
	t.Helper()
	opts := make([]server.ServerOption, 0, len(modules))
	for _, m := range modules {
		opts = append(opts, server.WithModule(m))
	}
	n, err := NewStandaloneNode(context.Background(), cfg, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func getWidget(ctx context.Context, conn grpc.ClientConnInterface) (moduletest.Widget, error) {
	resp := moduletest.NewResponse()
	err := conn.Invoke(ctx, moduletest.GetMethod, moduletest.NewRequest("w"), resp)
	return moduletest.WidgetOf(resp), err
}

// TestNode_ModuleConn: a node with no listener serves its module in process,
// and stops when it closes.
func TestNode_ModuleConn(t *testing.T) {
	mod := moduletest.New()
	n := newModuleNode(t, newTenantIsolationConfig(t), mod)
	conn := n.ModuleConn()
	require.NotNil(t, conn)

	got, err := getWidget(t.Context(), conn)
	require.NoError(t, err)
	require.Equal(t, moduletest.Widget{Name: "w"}, got)

	require.NoError(t, n.Close())
	require.True(t, n.ModuleConn() == nil, "a closed node still hands out a connection")
	_, err = getWidget(t.Context(), conn)
	var closed *transport.ClosedError
	require.True(t, errors.As(err, &closed), "a call after Close = %v, want *transport.ClosedError", err)
	require.EqualValues(t, 1, mod.Calls(moduletest.GetMethod))
}

// TestNode_ModuleConnUsesTheNodesAuth: the connection makes its calls through
// the node's own auth middleware.
func TestNode_ModuleConnUsesTheNodesAuth(t *testing.T) {
	cfg := newTenantIsolationConfig(t)
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
	cfg.Server.Host = "127.0.0.1"
	mod := moduletest.New()
	conn := newModuleNode(t, cfg, mod).ModuleConn()
	require.NotNil(t, conn)

	_, err := getWidget(t.Context(), conn)
	require.Equal(t, codes.Unauthenticated, status.Code(err), "anonymous: %v", err)
	stranger := auth.WithIdentity(t.Context(), &auth.Identity{Subject: "stranger", TenantID: "acme"})
	_, err = getWidget(stranger, conn)
	require.Equal(t, codes.PermissionDenied, status.Code(err), "no grant: %v", err)
	require.Zero(t, mod.Calls(moduletest.GetMethod))
}

// renamedModule is the test module under another name: WithModule refuses two
// modules with one name.
type renamedModule struct{ *moduletest.Module }

func (renamedModule) Name() string { return "renamed" }

// TestNewStandaloneNode_DuplicateModuleMethodRefused: two modules that serve
// one method fail the boot, also on a node with no listener to refuse them.
func TestNewStandaloneNode_DuplicateModuleMethodRefused(t *testing.T) {
	n, err := NewStandaloneNode(context.Background(), newTenantIsolationConfig(t),
		[]server.ServerOption{server.WithModule(moduletest.New()), server.WithModule(renamedModule{moduletest.New()})})
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var dup *embedded.DuplicateModuleMethodError
	require.True(t, errors.As(err, &dup), "NewStandaloneNode = %v, want *DuplicateModuleMethodError", err)
	require.Nil(t, n)
}
