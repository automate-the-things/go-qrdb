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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package quic

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestHandleAuditQuery_ConfinedToCallersTenant: the audit.Query frame answers
// only for the caller's own tenant. A payload naming another tenant is refused
// before the shared logger is reached, and Untenanted cannot ride in on the
// payload to add the platform's events.
func TestHandleAuditQuery_ConfinedToCallersTenant(t *testing.T) {
	var queried []audit.Filter
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	srv.auditLogger = &mockAuditLogger{queryFn: func(_ context.Context, f audit.Filter) (*audit.Page, error) {
		queried = append(queried, f)
		return &audit.Page{}, nil
	}}
	acme := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "a", TenantID: "acme"})

	_, err := srv.handleAuditQuery(acme, []byte(`{"tenant_id":"globex"}`))
	var denied *tenant.CrossTenantDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("err = %v; want *tenant.CrossTenantDeniedError", err)
	}
	if len(queried) != 0 {
		t.Fatalf("a refused query reached the logger with %+v", queried)
	}

	if _, err := srv.handleAuditQuery(acme, []byte(`{"Untenanted":true}`)); err != nil {
		t.Fatalf("unfiltered query: %v", err)
	}
	if len(queried) != 1 || queried[0].TenantID != "acme" || queried[0].Untenanted {
		t.Fatalf("logger queried with %+v; want acme alone", queried)
	}
}
