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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestNodeBindsNoCredentialWithoutAnAuditLogger: a program that gave its node
// no audit logger has nothing to record a binding on, so the node makes none.
func TestNodeBindsNoCredentialWithoutAnAuditLogger(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	bind := func(opts ...server.ServerOption) error {
		n, err := NewStandaloneNode(context.Background(), newMemoryNodeConfig(t), opts)
		require.NoError(t, err)
		t.Cleanup(func() { _ = n.Close() })
		store := n.Services().ServicePrincipals.Store
		p, err := store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"})
		require.NoError(t, err)
		_, bindErr := store.BindCertificate(ctx, &serviceprincipal.BindCertificateRequest{ID: p.ID, Name: "billing", Issuer: strings.Repeat("ab", 32)})
		held, err := store.Get(ctx, p.ID)
		require.NoError(t, err)
		require.Equal(t, bindErr == nil, len(held.Credentials) == 1)
		return bindErr
	}
	require.ErrorIs(t, bind(), serviceprincipal.ErrNoAuditSink)
	require.NoError(t, bind(server.WithAuditLogger(audit.NewRingBuffer(64))))
}
