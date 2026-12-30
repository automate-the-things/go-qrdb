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

package lifecycle_test

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildServices_AClientCredentialLogsIn: the node keeps a client
// credential's secret in its credential service, out of reach of the
// credential verbs, and its authenticator proves the record with it.
func TestBuildServices_AClientCredentialLogsIn(t *testing.T) {
	ctx := tenant.WithTenantID(t.Context(), tenantid.System)
	host := newLocalHost()
	defer func() { _ = host.Close() }()
	hub := watch.NewHub()
	defer hub.Close()
	barrier, registry, credSvc := newTestBarrier(t)
	node, err := lifecycle.BuildServices(ctx, lifecycle.Infra{
		Host:              host,
		WatchHub:          hub,
		DataDir:           t.TempDir(),
		Backend:           database.BackendMemory,
		SealBarrier:       barrier,
		BarrierRegistry:   registry,
		CredentialCoreSvc: credSvc,
		AuditLogger:       audit.NewRingBuffer(16),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Stop(ctx) }()

	principals := node.ServicePrincipals
	p, err := principals.Store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	made, err := principals.Store.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatalf("CreateClientCredential: %v", err)
	}
	login, err := principals.Logins.ServiceByClientCredential(ctx, made.ClientID, []byte(made.Secret))
	if err != nil || login.PrincipalID != p.ID {
		t.Fatalf("login = %+v, %v, want %s", login, err, p.ID)
	}
	var refused *auth.ServiceLoginRefusedError
	if _, err := principals.Logins.ServiceByClientCredential(ctx, made.ClientID, []byte("guess")); !errors.As(err, &refused) {
		t.Fatalf("wrong secret = %v, want ServiceLoginRefusedError", err)
	}
	ref := p.ID + "/" + made.CredentialID
	for _, name := range []string{ref, credentials.ServicePrincipalKeyPrefix + ref} {
		if _, err := node.Credential.CredentialRetrieveBuffer(ctx, name); !errors.Is(err, credentials.ErrCredentialNotFound) {
			t.Fatalf("read of %q through the credential verbs = %v, want ErrCredentialNotFound", name, err)
		}
	}
	if names, err := node.Credential.CredentialList(ctx); err != nil || len(names) != 0 {
		t.Fatalf("credential list = %v, %v, want none", names, err)
	}
}
