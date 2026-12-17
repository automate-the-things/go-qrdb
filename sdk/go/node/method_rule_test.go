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

//go:build !integration

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestNewStandaloneNode_MethodRuleRefusedWithoutAuthentication: an SDK node
// with authentication disabled refuses a method rule, even a misspelled one,
// instead of starting with the rule silently dropped (#2632).
func TestNewStandaloneNode_MethodRuleRefusedWithoutAuthentication(t *testing.T) {
	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = true
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort = freeTCPPort(t)

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnauthenticatedMethodRuleError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *UnauthenticatedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Nil(t, n)
}
