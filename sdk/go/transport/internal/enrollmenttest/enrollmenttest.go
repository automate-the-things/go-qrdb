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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// callTimeout bounds one call of a client.
const callTimeout = 30 * time.Second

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
	for _, c := range []struct {
		name   string
		client Client
		check  func(context.Context, Client) error
	}{
		{"refused changes store nothing", served, checkRefusedChanges},
		{"round trip", served, checkRoundTrip},
		{"one setting at a time", served, checkOneSettingAtATime},
		{"not configured", bare, checkNotConfigured},
		{"closed", served, checkClosed},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := c.check(t.Context(), c.client); err != nil {
				t.Error(err)
			}
		})
	}
}

// RunRemote is Run for a transport that reaches its server over a wire, plus a
// server whose cluster has not activated endorsement_enabled. The server start
// builds lists active as its active cluster features; nil is the report of a
// server that predates the list.
func RunRemote(t *testing.T, start func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service, active []string) Client) {
	t.Helper()
	Run(t, func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service) Client {
		t.Helper()
		return start(t, tenants, svc, []string{string(featuregate.EnrollmentEndorsement)})
	})
	for _, c := range []struct {
		name   string
		active []string
	}{
		{"older server", nil},
		{"not activated", []string{string(featuregate.PendingUserTTL)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tenants := authtest.NewTenants(t, tenantid.System, "acme")
			client := start(t, tenants, servicetest.NewTenantEnrollment(t, tenants, nil), c.active)
			if err := checkWithoutFeature(t.Context(), client); err != nil {
				t.Error(err)
			}
		})
	}
}

// checkWithoutFeature reports a request of both settings that is sent to a
// server without the feature, or a request of ek_required alone that is not.
func checkWithoutFeature(ctx context.Context, c Client) error {
	yes, no := true, false
	got, err := set(ctx, c, &transport.SetTenantEnrollmentRequest{TenantID: "acme", EKRequired: &no, EndorsementEnabled: &yes})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		return fmt.Errorf("a set of both settings = %+v, %v, want a *transport.CapabilityUnsupportedError", got, outcome(err))
	}
	if err := checkUnset(ctx, c, "acme"); err != nil {
		return fmt.Errorf("after a refused set of both settings: %w", err)
	}
	return checkRoundTrip(ctx, c)
}

// checkRefusedChanges reports a refused change that is accepted or stored.
func checkRefusedChanges(ctx context.Context, c Client) error {
	var errs []error
	if got, err := set(ctx, c, &transport.SetTenantEnrollmentRequest{TenantID: "acme"}); err == nil {
		errs = append(errs, fmt.Errorf("a set that names no setting = %+v, want an error", got))
	}
	var none *transport.NilRequestError
	if _, err := set(ctx, c, nil); !errors.As(err, &none) {
		errs = append(errs, fmt.Errorf("a nil request = %v, want a *transport.NilRequestError", outcome(err)))
	}
	if got, err := set(ctx, c, optOut("globex")); err == nil || !strings.Contains(err.Error(), "changed by another writer") {
		errs = append(errs, fmt.Errorf("a set that keeps losing = %+v, %v, want the contended refusal", got, outcome(err)))
	}
	if got, err := set(ctx, c, optOut("nosuchtenant")); err == nil {
		errs = append(errs, fmt.Errorf("a set for an unknown tenant = %+v, want an error", got))
	}
	if got, err := get(ctx, c, "nosuchtenant"); err == nil {
		errs = append(errs, fmt.Errorf("a read of an unknown tenant = %+v, want an error", got))
	}
	return errors.Join(append(errs, checkUnset(ctx, c, "acme"), checkUnset(ctx, c, "globex"))...)
}

// checkUnset reports a tenant that does not read as the default, not stored.
func checkUnset(ctx context.Context, c Client, id string) error {
	got, err := get(ctx, c, id)
	if err != nil {
		return fmt.Errorf("GetTenantEnrollment(%s): %w", id, err)
	}
	if *got != (transport.TenantEnrollment{TenantID: id, EKRequired: true}) {
		return fmt.Errorf("%s = %+v, want the default, not stored", id, got)
	}
	return nil
}

// checkRoundTrip reports a change that is not answered and read back as stored.
func checkRoundTrip(ctx context.Context, c Client) error {
	stored, err := set(ctx, c, optOut("acme"))
	if err != nil {
		return fmt.Errorf("SetTenantEnrollment: %w", err)
	}
	if stored.TenantID != "acme" || stored.EKRequired || !stored.EKRequiredSet || stored.EndorsementEnabled || stored.EndorsementEnabledSet || stored.UpdatedAt.IsZero() {
		return fmt.Errorf("set answered %+v, want acme's stored opt-out", stored)
	}
	got, err := get(ctx, c, "acme")
	if err != nil {
		return fmt.Errorf("GetTenantEnrollment: %w", err)
	}
	if !got.UpdatedAt.Equal(stored.UpdatedAt) || got.EKRequired || !got.EKRequiredSet || got.EndorsementEnabled || got.EndorsementEnabledSet || got.UpdatedBy != stored.UpdatedBy {
		return fmt.Errorf("read back %+v, want %+v", got, stored)
	}
	return nil
}

// checkOneSettingAtATime reports a change of one of acme's settings that
// moves the other, or a request of both that does not store both.
func checkOneSettingAtATime(ctx context.Context, c Client) error {
	yes, no := true, false
	type settings struct{ ekRequired, endorsementEnabled bool }
	for _, step := range []struct {
		name string
		req  transport.SetTenantEnrollmentRequest
		want settings
	}{
		{"both", transport.SetTenantEnrollmentRequest{EKRequired: &no, EndorsementEnabled: &yes}, settings{false, true}},
		{"ek_required", transport.SetTenantEnrollmentRequest{EKRequired: &yes}, settings{true, true}},
		{"endorsement_enabled", transport.SetTenantEnrollmentRequest{EndorsementEnabled: &no}, settings{true, false}},
	} {
		step.req.TenantID = "acme"
		stored, err := set(ctx, c, &step.req)
		if err != nil {
			return fmt.Errorf("set of %s: %w", step.name, err)
		}
		if (settings{stored.EKRequired, stored.EndorsementEnabled}) != step.want || !stored.EKRequiredSet || !stored.EndorsementEnabledSet {
			return fmt.Errorf("set of %s answered %+v, want %+v, both stored", step.name, stored, step.want)
		}
		got, err := get(ctx, c, "acme")
		if err != nil {
			return fmt.Errorf("read after a set of %s: %w", step.name, err)
		}
		if (settings{got.EKRequired, got.EndorsementEnabled}) != step.want || !got.EKRequiredSet || !got.EndorsementEnabledSet {
			return fmt.Errorf("after a set of %s read %+v, want %+v, both stored", step.name, got, step.want)
		}
	}
	return nil
}

// checkNotConfigured reports a node without the service that answers.
func checkNotConfigured(ctx context.Context, c Client) error {
	var errs []error
	if got, err := set(ctx, c, optOut("acme")); err == nil {
		errs = append(errs, fmt.Errorf("set without the service = %+v, want an error", got))
	}
	if got, err := get(ctx, c, "acme"); err == nil {
		errs = append(errs, fmt.Errorf("get without the service = %+v, want an error", got))
	}
	return errors.Join(errs...)
}

// checkClosed closes c and reports a call that is not refused as closed.
func checkClosed(ctx context.Context, c Client) error {
	if err := c.Close(); err != nil {
		return fmt.Errorf("Close: %w", err)
	}
	var errs []error
	var closed *transport.ClosedError
	if _, err := set(ctx, c, optOut("acme")); !errors.As(err, &closed) {
		errs = append(errs, fmt.Errorf("set on a closed client = %v, want a *transport.ClosedError", outcome(err)))
	}
	if _, err := get(ctx, c, "acme"); !errors.As(err, &closed) {
		errs = append(errs, fmt.Errorf("get on a closed client = %v, want a *transport.ClosedError", outcome(err)))
	}
	return errors.Join(errs...)
}

// outcome words err for a report, nil included.
func outcome(err error) string {
	if err == nil {
		return "no error"
	}
	return err.Error()
}

func optOut(id string) *transport.SetTenantEnrollmentRequest {
	required := false
	return &transport.SetTenantEnrollmentRequest{TenantID: id, EKRequired: &required}
}

func set(ctx context.Context, c Client, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	return c.SetTenantEnrollment(ctx, req)
}

func get(ctx context.Context, c Client, id string) (*transport.TenantEnrollment, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	return c.GetTenantEnrollment(ctx, id)
}
