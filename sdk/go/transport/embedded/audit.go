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

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/auditconv"
)

// MissingAuditLoggerError is returned by the embedded AuditClient when it is
// invoked without an injected audit.AuditLogger. Wire one up via
// WithAuditLogger to enable audit emission and queries.
type MissingAuditLoggerError struct{}

// Error returns a human-readable description.
func (e *MissingAuditLoggerError) Error() string {
	return "embedded: audit logger is not configured"
}

// auditClient is the embedded implementation of transport.AuditClient. It
// wraps the node's audit.AuditLogger, converting between the SDK transport
// audit types and the internal pkg/audit types on each call. The logger's
// Emit contract is best-effort and non-blocking, so EmitAudit always returns
// nil once the event is handed off.
type auditClient struct {
	transport *Transport
}

// Compile-time interface assertion.
var _ transport.AuditClient = (*auditClient)(nil)

// EmitAudit records a compliance-grade audit event through the wrapped
// AuditLogger and returns whether it was recorded.
//
// PROPAGATED, not best-effort: the caller asked for this event to be
// recorded and has nothing else to go on. A nil return means the sink
// reached its durability boundary; a non-nil return is the sink's own
// *audit.WriteError naming the backend that refused. Before go-qrdb#335 this
// returned nil unconditionally, which told an embedder its compliance record
// had landed when it had not.
func (c *auditClient) EmitAudit(ctx context.Context, ev transport.AuditEvent) error {
	ctx, err := c.transport.admit(ctx, "AuditClient.EmitAudit")
	if err != nil {
		return err
	}
	if c.transport.auditLogger == nil {
		return &MissingAuditLoggerError{}
	}
	// No RBAC permission gates emitting a compliance event -- there is no
	// network route for it, and any authenticated caller may record one.
	// What must never happen is trusting a caller-supplied TenantID: the
	// event is stamped with the CALLER's own tenant, exactly as every other
	// embedded operation resolves its tenant, so a record can never read as
	// having been made by a tenant that did not make it. This applies
	// whether or not an AuthMiddleware is configured, because it is not an
	// authorization decision.
	ev.TenantID = tenant.CallerTenant(ctx)
	return c.transport.auditLogger.Emit(ctx, auditconv.EventToDomain(ev))
}

// QueryAudit returns a paginated page of audit events matching the filter
// through the wrapped AuditLogger, confined to the caller's own tenant
// (tenant.ConfineAuditFilter) exactly as on the network transports: the
// identity in ctx when there is one, otherwise the tenant bound to ctx. A
// filter naming another tenant is refused with *tenant.CrossTenantDeniedError.
func (c *auditClient) QueryAudit(ctx context.Context, f transport.AuditFilter) (*transport.AuditPage, error) {
	ctx, err := c.transport.admit(ctx, "AuditClient.QueryAudit")
	if err != nil {
		return nil, err
	}
	if err := c.transport.authorize(ctx, "AuditClient.QueryAudit"); err != nil {
		return nil, err
	}

	var logger audit.AuditLogger
	switch {
	case f.Replicated && c.transport.replicatedAudit == nil:
		return nil, &MissingAuditLoggerError{}
	case f.Replicated:
		logger = c.transport.replicatedAudit
	case c.transport.auditLogger == nil:
		return nil, &MissingAuditLoggerError{}
	default:
		logger = c.transport.auditLogger
	}

	confined, err := tenant.ConfineAuditFilter(ctx, auditconv.FilterToDomain(f))
	if err != nil {
		return nil, err
	}
	page, err := logger.Query(ctx, confined)
	if err != nil {
		return nil, translateError(err)
	}
	return auditconv.PageToTransport(page), nil
}

// auditVerificationReportToTransport converts an internal
// *audit.VerificationReport to the SDK's *transport.AuditVerifyResult.
func auditVerificationReportToTransport(r *audit.VerificationReport) *transport.AuditVerifyResult {
	return &transport.AuditVerifyResult{
		Verified: r.Verified,
		Reason:   r.Reason,
		Files:    r.Files,
		Records:  r.Records,
		Order:    r.Order,
		Genesis:  r.Genesis,
		Seed:     r.Seed,
		Handoff:  r.Handoff,
	}
}

// VerifyChain verifies the wrapped AuditLogger's tamper-evidence hash chain.
// A non-nil error means verification could not be PERFORMED (unsupported
// backend, missing file, or a rotation race); a successful result with
// Verified=false is a TAMPER VERDICT, not an error -- see pkg/audit.Verify.
func (c *auditClient) VerifyChain(ctx context.Context) (*transport.AuditVerifyResult, error) {
	ctx, err := c.transport.admit(ctx, "AuditClient.VerifyChain")
	if err != nil {
		return nil, err
	}
	if err := c.transport.authorize(ctx, "AuditClient.VerifyChain"); err != nil {
		return nil, err
	}
	if c.transport.auditLogger == nil {
		return nil, &MissingAuditLoggerError{}
	}
	report, err := audit.Verify(ctx, c.transport.auditLogger)
	if err != nil {
		return nil, translateError(err)
	}
	return auditVerificationReportToTransport(report), nil
}

// VerifyReplicatedChain verifies the cluster-wide, per-tenant-opt-in
// replicated audit chain's hash continuity for tenantID
// (docs/audit/architecture.md#cluster-wide-replicated-trail), confined to
// the caller's own tenant (tenant.Confine). A tenant whose replicated-audit
// entitlement is off is refused rather than answering a trivially-true
// report for a chain that was never written to.
func (c *auditClient) VerifyReplicatedChain(ctx context.Context, tenantID string) (*transport.ChainContinuityResult, error) {
	ctx, err := c.transport.admit(ctx, "AuditClient.VerifyReplicatedChain")
	if err != nil {
		return nil, err
	}
	if err := c.transport.authorize(ctx, "AuditClient.VerifyReplicatedChain"); err != nil {
		return nil, err
	}
	if c.transport.replicatedAudit == nil {
		return nil, &MissingAuditLoggerError{}
	}

	confined, err := tenant.Confine(ctx, tenantID, "verify replicated audit chain")
	if err != nil {
		return nil, err
	}
	report, err := c.transport.replicatedAudit.VerifyTenantChain(ctx, confined)
	if err != nil {
		return nil, translateError(err)
	}
	return &transport.ChainContinuityResult{
		Verified: report.Verified,
		Reason:   report.Reason,
		Records:  report.Records,
		Head:     report.Head,
		Low:      report.Low,
		Genesis:  report.Genesis,
	}, nil
}

// AuditClient returns the embedded audit client projection. Implements
// transport.AuditProvider. Returns nil when no AuditLogger has been injected
// so the SDK accessor degrades to nil rather than surfacing a logger-less
// client.
func (t *Transport) AuditClient() transport.AuditClient {
	if t.auditLogger == nil {
		return nil
	}
	return &auditClient{transport: t}
}

// WithAuditLogger injects an audit.AuditLogger into the embedded transport.
// The logger backs the AuditClient's EmitAudit and QueryAudit methods.
func WithAuditLogger(logger audit.AuditLogger) Option {
	return func(t *Transport) {
		t.auditLogger = logger
	}
}

// WithReplicatedAuditLogger injects the cluster-wide, per-tenant-opt-in
// replicated audit sink (docs/audit/architecture.md#cluster-wide-replicated-trail)
// into the embedded transport. It backs AuditClient's replicated=true
// QueryAudit branch and VerifyReplicatedChain.
func WithReplicatedAuditLogger(l *service.OptInAuditLogger) Option {
	return func(t *Transport) {
		t.replicatedAudit = l
	}
}
