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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// Each call on a connection that presented a delegation reads the records it
// rests on again: disabling its holder or its maker refuses the next one.
func TestDelegated_NextCallAfterARecordIsDisabled(t *testing.T) {
	record := func(id, name string, active bool) authtest.Record {
		return authtest.Record{Name: name, ServiceRecord: auth.ServiceRecord{TenantID: "acme", PrincipalID: id, Active: active}}
	}
	holder, maker := record("h1", dlgPrincipal, true), record("m1", "deployer", true)
	d := authtest.NewDelegation(t, delegation.Grant{
		Tenant: "acme", Principal: dlgPrincipal, Scope: []string{string(permission.KVGet)},
		Holders: []delegation.Record{{Tenant: "acme", ID: "h1"}}, Maker: delegation.Record{Tenant: "acme", ID: "m1"},
	})
	for name, after := range map[string][]authtest.Record{
		"holder disabled": {record("h1", dlgPrincipal, false), maker},
		"holder deleted":  {maker},
		"maker disabled":  {holder, record("m1", "deployer", false)},
		"maker deleted":   {holder},
	} {
		t.Run(name, func(t *testing.T) {
			services := &authtest.Services{Records: []authtest.Record{holder, maker}}
			m := dlgMiddleware(t, d.NewAuthenticator(auth.WithServiceCredentials(services)), WithAuditLogger(audit.NewRingBuffer(16)))
			call := func() error {
				ctx, id, err := m.Authenticate(d.Context(context.Background()))
				if err != nil {
					return err
				}
				return m.authorize(ctx, id, permission.KVGet)
			}
			if err := call(); err != nil {
				t.Fatalf("before: %v", err)
			}
			services.SetRecords(after...)
			var refused *auth.DelegationRefusedError
			if err := call(); !errors.As(err, &refused) {
				t.Fatalf("after: err = %v, want *auth.DelegationRefusedError", err)
			}
		})
	}
}
