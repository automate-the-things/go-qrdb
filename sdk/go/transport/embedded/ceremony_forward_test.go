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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ceremonyCtx is a tenant service ceremony context in acme whose per-call
// check admits, so only the gate and the forwarding path decide.
func ceremonyCtx() context.Context {
	id := auth.NewTenantServiceCeremony("xkms", "acme", []string{"kv:put", "lease:read", "users:read"})
	return auth.WithCeremonyCheck(auth.WithIdentity(acmeCtx(), id), func(context.Context) error { return nil })
}

// TestForwarding_ATenantServiceCeremonyIsNeverForwarded proves a ceremony
// call on a follower never reaches the leader: the forwarding path refuses
// the ceremony identity outright rather than sending it as the configured
// (embedded) caller, and every forwardable method is refused locally by the
// ceremony gate before any frame is built.
func TestForwarding_ATenantServiceCeremonyIsNeverForwarded(t *testing.T) {
	ctx := ceremonyCtx()

	f := &replicaForwarding{caller: fixedCaller{id: alice}}
	got, err := f.callerFor(ctx)
	var refused *auth.CeremonyOperationRefusedError
	if got != nil || !errors.As(err, &refused) || !errors.Is(err, auth.ErrCeremonyOperationRefused) {
		t.Fatalf("callerFor(ceremony) = %+v, %v; want *CeremonyOperationRefusedError and no caller", got, err)
	}

	for name, tc := range map[string]struct {
		opts []Option
		call func(*Transport) error
	}{
		"to a replica": {
			opts: []Option{WithServiceRegistry(&nonReplicaRegistry{})},
			call: func(tr *Transport) error {
				scoped, err := tr.WithDatabase("orders")
				if err != nil {
					return err
				}
				return scoped.(transport.KVClient).Put(ctx, "k1", []byte("v1"))
			},
		},
		"to the lease leader": {
			opts: []Option{WithLeaseService(&mockLeaseService{}), WithServiceRegistry(&followerLeaseRegistry{leaderAddr: "192.0.2.2:7000"})},
			call: func(tr *Transport) error {
				scoped, err := tr.WithDatabase("orders")
				if err != nil {
					return err
				}
				_, err = scoped.(transport.LeaseClient).LeaseTimeToLive(ctx, 7)
				return err
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			fwd := &recordingForwarder{status: wire.StatusOK}
			tr, err := New(newMockKVService(), &mockAdminService{}, append(tc.opts, WithReplicaForwarding(fwd, fixedCaller{id: alice}))...)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := tc.call(tr); !errors.Is(err, auth.ErrCeremonyOperationRefused) {
				t.Fatalf("call = %v; want auth.ErrCeremonyOperationRefused", err)
			}
			if len(fwd.calls) != 0 || len(fwd.leaderCalls) != 0 {
				t.Fatalf("forwarded %+v / %+v; want no frame for a ceremony identity", fwd.calls, fwd.leaderCalls)
			}
		})
	}
}

// TestForwarding_AServicePrincipalIsForwardedAsItself: a call bound to a
// service principal's login leaves this node as that principal, never as the
// configured caller, whose authority is another's.
func TestForwarding_AServicePrincipalIsForwardedAsItself(t *testing.T) {
	service := authtest.ServiceIdentity(t, auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp-1", CredentialID: "cred-1", Name: "billing"})
	f := &replicaForwarding{caller: fixedCaller{id: alice}}
	got, err := f.callerFor(auth.WithIdentity(acmeCtx(), service))
	if err != nil || got != service {
		t.Fatalf("callerFor = %+v, %v; want the service principal", got, err)
	}
}
