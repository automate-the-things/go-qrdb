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

// Package enrollmenttest drives a tenant's enrollment settings through a
// transport of the Go SDK.
package enrollmenttest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Client is the part of a transport the settings are read and set through.
type Client interface {
	SetTenantEnrollment(ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error)
	GetTenantEnrollment(ctx context.Context, tenantID string) (*transport.TenantEnrollment, error)
	Close() error
}

// Run connects a client to the real server start builds over tenants and svc,
// and drives the settings through it. svc is nil for a node without the
// service. Every change of globex's settings loses to another writer.
func Run(t *testing.T, start func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service) Client) {
	t.Helper()
	tenants := authtest.NewTenants(t, tenantid.System, "acme", "globex")
	served := start(t, tenants, servicetest.NewTenantEnrollment(t, tenants, nil, "globex"))
	bare := start(t, tenants, nil)
	optOut := func(id string) *transport.SetTenantEnrollmentRequest {
		required := false
		return &transport.SetTenantEnrollmentRequest{TenantID: id, EKRequired: &required}
	}
	bounded := func(t *testing.T) context.Context {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		t.Cleanup(cancel)
		return ctx
	}
	unset := func(t *testing.T, id string) {
		t.Helper()
		got, err := served.GetTenantEnrollment(bounded(t), id)
		if err != nil {
			t.Fatalf("GetTenantEnrollment(%s): %v", id, err)
		}
		if *got != (transport.TenantEnrollment{TenantID: id, EKRequired: true}) {
			t.Fatalf("%s = %+v, want the default, not stored", id, got)
		}
	}

	t.Run("refused changes store nothing", func(t *testing.T) {
		if got, err := served.SetTenantEnrollment(bounded(t), &transport.SetTenantEnrollmentRequest{TenantID: "acme"}); err == nil {
			t.Errorf("a set that names no setting = %+v, want an error", got)
		}
		var none *transport.NilRequestError
		if _, err := served.SetTenantEnrollment(bounded(t), nil); !errors.As(err, &none) {
			t.Errorf("a nil request = %v, want a *transport.NilRequestError", err)
		}
		if got, err := served.SetTenantEnrollment(bounded(t), optOut("globex")); err == nil || !strings.Contains(err.Error(), "changed by another writer") {
			t.Errorf("a set that keeps losing = %+v, %v, want the contended refusal", got, err)
		}
		if got, err := served.SetTenantEnrollment(bounded(t), optOut("nosuchtenant")); err == nil {
			t.Errorf("a set for an unknown tenant = %+v, want an error", got)
		}
		if got, err := served.GetTenantEnrollment(bounded(t), "nosuchtenant"); err == nil {
			t.Errorf("a read of an unknown tenant = %+v, want an error", got)
		}
		unset(t, "acme")
		unset(t, "globex")
	})

	t.Run("round trip", func(t *testing.T) {
		stored, err := served.SetTenantEnrollment(bounded(t), optOut("acme"))
		if err != nil {
			t.Fatalf("SetTenantEnrollment: %v", err)
		}
		if stored.TenantID != "acme" || stored.EKRequired || !stored.EKRequiredSet || stored.UpdatedAt.IsZero() {
			t.Fatalf("set answered %+v, want acme's stored opt-out", stored)
		}
		got, err := served.GetTenantEnrollment(bounded(t), "acme")
		if err != nil {
			t.Fatalf("GetTenantEnrollment: %v", err)
		}
		if !got.UpdatedAt.Equal(stored.UpdatedAt) || got.EKRequired || !got.EKRequiredSet || got.UpdatedBy != stored.UpdatedBy {
			t.Fatalf("read back %+v, want %+v", got, stored)
		}
	})

	t.Run("not configured", func(t *testing.T) {
		if got, err := bare.SetTenantEnrollment(bounded(t), optOut("acme")); err == nil {
			t.Errorf("set without the service = %+v, want an error", got)
		}
		if got, err := bare.GetTenantEnrollment(bounded(t), "acme"); err == nil {
			t.Errorf("get without the service = %+v, want an error", got)
		}
	})

	t.Run("closed", func(t *testing.T) {
		if err := served.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		var closed *transport.ClosedError
		if _, err := served.SetTenantEnrollment(bounded(t), optOut("acme")); !errors.As(err, &closed) {
			t.Errorf("set on a closed client = %v, want a *transport.ClosedError", err)
		}
		if _, err := served.GetTenantEnrollment(bounded(t), "acme"); !errors.As(err, &closed) {
			t.Errorf("get on a closed client = %v, want a *transport.ClosedError", err)
		}
	})
}
