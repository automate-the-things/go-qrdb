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

package conformance

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	// principalPayroll and principalReports are services billingPolicy names
	// beside principalName.
	principalPayroll = "payroll"
	principalReports = "reports"

	// watchEndLimit bounds the wait for the end of an idle watch. It is far
	// above the time the server takes, so only a watch that does not end
	// reaches it.
	watchEndLimit = 60 * time.Second
)

// openService is a service that logged in and stays connected, with a watch
// it opened.
type openService struct {
	record *transport.ServicePrincipal
	client *sdk.Client
	secret *transport.ServicePrincipalClientCredential
	events *eventStream
}

// openService creates the service principal name of principalVault, gives it a
// certificate and a client credential, and connects it with a watch on its
// own key that has delivered an event.
func (c *principalCell) openService(t *testing.T, ca *qrdbdharness.CA, issuer, name string) *openService {
	t.Helper()
	client, ctx := c.principals(t, principalVault)
	p, err := client.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: name})
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	if _, err := client.BindServicePrincipalCertificate(ctx, &transport.BindServicePrincipalCertificateRequest{
		ID: p.ID, Issuer: issuer, Name: workloadOf(name),
	}); err != nil {
		t.Fatalf("bind the certificate of %s: %v", name, err)
	}
	s := &openService{record: p}
	if s.secret, err = client.CreateServicePrincipalClientCredential(ctx, p.ID); err != nil {
		t.Fatalf("create the client credential of %s: %v", name, err)
	}
	if s.client, err = c.openWithCertificate(t, ca, principalVault, workloadOf(name)); err != nil {
		t.Fatalf("connect %s: %v", name, err)
	}
	if err := c.readOpen(t, s); err != nil {
		t.Fatalf("the read of %s: %v", name, err)
	}
	if c.tk == restTransport {
		if status := c.readWithSecret(t, s.secret.ClientID, s.secret.Secret); status != http.StatusOK {
			t.Fatalf("the client credential of %s = %d, want 200", name, status)
		}
	}
	watchCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ch, err := s.client.Watch().Watch(watchCtx, watchedKey(name), transport.WatchOptions{})
	if err != nil {
		t.Fatalf("the watch of %s: %v", name, err)
	}
	s.events = &eventStream{ch: ch}
	c.requireWatchDelivers(t, s)
	return s
}

func workloadOf(name string) string { return name + "-job" }

func watchedKey(name string) string { return "watched/" + name }

// readOpen reads a key over the connection s holds.
func (c *principalCell) readOpen(t *testing.T, s *openService) error {
	t.Helper()
	_, err := s.client.KV().Get(boundedCtx(t), "k")
	return err
}

// requireWatchDelivers writes the key s watches until the watch has an event.
func (c *principalCell) requireWatchDelivers(t *testing.T, s *openService) {
	t.Helper()
	owner, ctx := c.as(t, principalVault), boundedCtx(t)
	put := func() {
		if err := owner.kv.Put(owner.ctx, watchedKey(s.record.Name), []byte("v")); err != nil {
			t.Errorf("put the watched key: %v", err)
		}
	}
	put()
	s.events.next(t, ctx, put)
}

// requireEnded requires that nothing s held or can present reaches the
// tenant: its open connection's next call, its open watch, a new connection
// and, over the one transport that takes it, its client credential.
func (c *principalCell) requireEnded(t *testing.T, ca *qrdbdharness.CA, s *openService, how string) {
	t.Helper()
	name := s.record.Name
	requireNotAccepted(t, "the next call of the "+how+" "+name, c.readOpen(t, s))
	requireNotAccepted(t, "a new connection of the "+how+" "+name, c.readWithCertificate(t, ca, principalVault, workloadOf(name)))
	if c.tk == restTransport {
		if status := c.readWithSecret(t, s.secret.ClientID, s.secret.Secret); status != http.StatusUnauthorized {
			t.Errorf("the client credential of the %s %s = %d, want 401", how, name, status)
		}
	}
	limit := time.NewTimer(watchEndLimit)
	defer limit.Stop()
	for {
		select {
		case resp, open := <-s.events.ch:
			if !open || resp.Canceled {
				return
			}
		case <-limit.C:
			t.Errorf("the watch of the %s %s was still open after %s", how, name, watchEndLimit)
			return
		}
	}
}

// TestServicePrincipalDisable_EndsItEverywhere_OnEveryTransport disables one
// connected service and deletes another over each network transport. Each
// loses its open connection, its open watch and every login at once; another
// tenant's caller ends neither; and a third service goes on.
func TestServicePrincipalDisable_EndsItEverywhere_OnEveryTransport(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		if !tk.remote() {
			continue // In process there is no connection and no credential.
		}
		t.Run(string(tk), func(t *testing.T) {
			c := bootCredentialCell(t, tk)
			owner := c.as(t, principalVault)
			if err := owner.kv.Put(owner.ctx, "k", []byte("v")); err != nil {
				t.Fatalf("seed k: %v", err)
			}
			for _, id := range []string{principalVault, principalOther} {
				c.grant(t, id, append(principalPermissions(), permission.TrustAnchorsAdd)...)
			}
			ca, issuer := c.authority(t, principalVault)
			disabled := c.openService(t, ca, issuer, principalName)
			deleted := c.openService(t, ca, issuer, principalPayroll)
			stays := c.openService(t, ca, issuer, principalReports)

			other, ctx := c.principals(t, principalOther)
			if _, err := other.DisableServicePrincipal(ctx, disabled.record.ID); err == nil {
				t.Errorf("%s disabled %s's service principal", principalOther, principalVault)
			}
			if err := other.DeleteServicePrincipal(ctx, deleted.record.ID); err == nil {
				t.Errorf("%s deleted %s's service principal", principalOther, principalVault)
			}
			for _, s := range []*openService{disabled, deleted} {
				if err := c.readOpen(t, s); err != nil {
					t.Errorf("%s after another tenant's attempt: %v", s.record.Name, err)
				}
				c.requireWatchDelivers(t, s)
			}

			client, ctx := c.principals(t, principalVault)
			if _, err := client.DisableServicePrincipal(ctx, disabled.record.ID); err != nil {
				t.Fatalf("disable: %v", err)
			}
			c.requireEnded(t, ca, disabled, "disabled")
			if err := c.readOpen(t, deleted); err != nil {
				t.Errorf("%s, before its own delete: %v", principalPayroll, err)
			}
			if err := client.DeleteServicePrincipal(ctx, deleted.record.ID); err != nil {
				t.Fatalf("delete: %v", err)
			}
			c.requireEnded(t, ca, deleted, "deleted")

			if err := c.readOpen(t, stays); err != nil {
				t.Errorf("%s, which nobody disabled: %v", principalReports, err)
			}
			c.requireWatchDelivers(t, stays)
		})
	}
}
