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

package enrollmenttest

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollmentsend"
)

var errBroken = errors.New("broken client")

// connect returns a client that behaves, over the real service.
func connect(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service) Client {
	t.Helper()
	c, err := embedded.New(struct{ service.KVServicer }{}, struct{ service.AdminServicer }{},
		embedded.WithTenantService(tenants), embedded.WithTenantEnrollment(svc))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	return c
}

func TestRun(t *testing.T) {
	Run(t, connect)
}

// remoteClient runs the remote transports' check before a set.
type remoteClient struct {
	Client
	active []string
}

func (r remoteClient) SetTenantEnrollment(ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
	err := enrollmentsend.Require(ctx, req, func(context.Context) (*transport.CapabilitiesResponse, error) {
		return &transport.CapabilitiesResponse{ActiveFeatures: r.active}, nil
	}, http.StatusForbidden)
	if err != nil {
		return nil, err
	}
	return r.Client.SetTenantEnrollment(ctx, req)
}

func TestRunRemote(t *testing.T) {
	RunRemote(t, func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service, active []string) Client {
		t.Helper()
		return remoteClient{Client: connect(t, tenants, svc), active: active}
	})
}

func TestCheckWithoutFeature_ReportsBrokenClients(t *testing.T) {
	for _, tc := range []struct {
		name string
		rule brokenClient
		want string
	}{
		{"sends both settings", brokenClient{set: answerSet("acme")}, "a set of both settings"},
		{"stores a refused change", brokenClient{get: answerGet("acme", storedOptOut("acme"), nil)}, "after a refused set of both settings"},
		{"refuses a set of ek_required", brokenClient{set: func(c Client, ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
			if req.EndorsementEnabled == nil {
				return nil, errBroken
			}
			return c.SetTenantEnrollment(ctx, req)
		}}, "SetTenantEnrollment: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tenants := authtest.NewTenants(t, tenantid.System, "acme")
			broken := tc.rule
			broken.Client = remoteClient{Client: connect(t, tenants, servicetest.NewTenantEnrollment(t, tenants, nil))}
			if err := checkWithoutFeature(t.Context(), &broken); err == nil || !strings.HasPrefix(err.Error(), tc.want) {
				t.Errorf("reported %v, want %q", err, tc.want)
			}
		})
	}
}

// brokenClient passes each call to Client unless the rule it breaks is set.
type brokenClient struct {
	Client
	set   func(c Client, ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error)
	get   func(c Client, ctx context.Context, id string) (*transport.TenantEnrollment, error)
	close func() error
}

func (b *brokenClient) SetTenantEnrollment(ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
	if b.set != nil {
		return b.set(b.Client, ctx, req)
	}
	return b.Client.SetTenantEnrollment(ctx, req)
}

func (b *brokenClient) GetTenantEnrollment(ctx context.Context, id string) (*transport.TenantEnrollment, error) {
	if b.get != nil {
		return b.get(b.Client, ctx, id)
	}
	return b.Client.GetTenantEnrollment(ctx, id)
}

func (b *brokenClient) Close() error {
	if b.close != nil {
		return b.close()
	}
	return b.Client.Close()
}

// storedOptOut is the answer of a client that holds id's opt-out.
func storedOptOut(id string) *transport.TenantEnrollment {
	return &transport.TenantEnrollment{TenantID: id, EKRequiredSet: true, UpdatedAt: time.Unix(1, 0)}
}

// answerSet answers a set of tenant id with the stored opt-out, whatever the
// service says.
func answerSet(id string) func(Client, context.Context, *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
	return func(c Client, ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
		if req != nil && req.TenantID == id {
			return storedOptOut(id), nil
		}
		return c.SetTenantEnrollment(ctx, req)
	}
}

// answerGet answers a read of tenant id with got and err.
func answerGet(id string, got *transport.TenantEnrollment, err error) func(Client, context.Context, string) (*transport.TenantEnrollment, error) {
	return func(c Client, ctx context.Context, asked string) (*transport.TenantEnrollment, error) {
		if asked == id {
			return got, err
		}
		return c.GetTenantEnrollment(ctx, asked)
	}
}

func refuseSet(Client, context.Context, *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
	return nil, errBroken
}

func TestChecksReportBrokenClients(t *testing.T) {
	for _, tc := range []struct {
		name  string
		check func(context.Context, Client) error
		bare  bool // the node has no service
		rule  brokenClient
		want  string
	}{
		{name: "accepts a set that names no setting", check: checkRefusedChanges,
			rule: brokenClient{set: answerSet("acme")}, want: "a set that names no setting"},
		{name: "answers a nil request with another error", check: checkRefusedChanges,
			rule: brokenClient{set: func(c Client, ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
				if req == nil {
					return nil, errBroken
				}
				return c.SetTenantEnrollment(ctx, req)
			}}, want: "a nil request"},
		{name: "accepts a set that keeps losing", check: checkRefusedChanges,
			rule: brokenClient{set: answerSet("globex")}, want: "a set that keeps losing"},
		{name: "hides why a set was refused", check: checkRefusedChanges,
			rule: brokenClient{set: func(c Client, ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
				if req != nil && req.TenantID == "globex" {
					return nil, errBroken
				}
				return c.SetTenantEnrollment(ctx, req)
			}}, want: "a set that keeps losing"},
		{name: "accepts a set for an unknown tenant", check: checkRefusedChanges,
			rule: brokenClient{set: answerSet("nosuchtenant")}, want: "a set for an unknown tenant"},
		{name: "reads an unknown tenant", check: checkRefusedChanges,
			rule: brokenClient{get: answerGet("nosuchtenant", storedOptOut("nosuchtenant"), nil)}, want: "a read of an unknown tenant"},
		{name: "stores a refused change that names no setting", check: checkRefusedChanges,
			rule: brokenClient{get: answerGet("acme", storedOptOut("acme"), nil)}, want: "acme = "},
		{name: "stores a refused change that lost", check: checkRefusedChanges,
			rule: brokenClient{get: answerGet("globex", storedOptOut("globex"), nil)}, want: "globex = "},
		{name: "cannot read after a refused change", check: checkRefusedChanges,
			rule: brokenClient{get: answerGet("globex", nil, errBroken)}, want: "GetTenantEnrollment(globex)"},

		{name: "refuses a valid set", check: checkRoundTrip,
			rule: brokenClient{set: refuseSet}, want: "SetTenantEnrollment: "},
		{name: "answers a set with the default", check: checkRoundTrip,
			rule: brokenClient{set: func(Client, context.Context, *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
				return &transport.TenantEnrollment{TenantID: "acme", EKRequired: true}, nil
			}}, want: "set answered"},
		{name: "cannot read a stored value", check: checkRoundTrip,
			rule: brokenClient{get: answerGet("acme", nil, errBroken)}, want: "GetTenantEnrollment: "},
		{name: "loses the stored value", check: checkRoundTrip,
			rule: brokenClient{get: answerGet("acme", &transport.TenantEnrollment{TenantID: "acme", EKRequired: true}, nil)}, want: "read back"},

		{name: "refuses a set of one setting", check: checkOneSettingAtATime,
			rule: brokenClient{set: refuseSet}, want: "set of both: "},
		{name: "drops endorsement_enabled", check: checkOneSettingAtATime,
			rule: brokenClient{set: answerSet("acme")}, want: "set of both answered"},
		{name: "cannot read both settings", check: checkOneSettingAtATime,
			rule: brokenClient{get: answerGet("acme", nil, errBroken)}, want: "read after a set of both"},
		{name: "reads one setting only", check: checkOneSettingAtATime,
			rule: brokenClient{get: answerGet("acme", storedOptOut("acme"), nil)}, want: "after a set of both read"},

		{name: "sets without the service", check: checkNotConfigured, bare: true,
			rule: brokenClient{set: answerSet("acme")}, want: "set without the service"},
		{name: "reads without the service", check: checkNotConfigured, bare: true,
			rule: brokenClient{get: answerGet("acme", storedOptOut("acme"), nil)}, want: "get without the service"},

		{name: "fails to close", check: checkClosed,
			rule: brokenClient{close: func() error { return errBroken }}, want: "Close: "},
		{name: "sets after Close", check: checkClosed,
			rule: brokenClient{set: answerSet("acme")}, want: "set on a closed client"},
		{name: "reads after Close", check: checkClosed,
			rule: brokenClient{get: answerGet("acme", storedOptOut("acme"), nil)}, want: "get on a closed client"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tenants := authtest.NewTenants(t, tenantid.System, "acme", "globex")
			newClient := func() Client {
				if tc.bare {
					return connect(t, tenants, nil)
				}
				return connect(t, tenants, servicetest.NewTenantEnrollment(t, tenants, nil, "globex"))
			}
			if err := tc.check(t.Context(), newClient()); err != nil {
				t.Fatalf("a client that behaves is reported: %v", err)
			}
			broken := tc.rule
			broken.Client = newClient()
			err := tc.check(t.Context(), &broken)
			if err == nil {
				t.Fatal("the broken client is not reported")
			}
			if msg := err.Error(); !strings.HasPrefix(msg, tc.want) || strings.Contains(msg, "\n") {
				t.Errorf("reported %q, want only the broken rule %q", msg, tc.want)
			}
		})
	}
}
