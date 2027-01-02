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

package node

import (
	"context"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ReservedCredentials is the hosting program's in-process handle on the
// credentials under one reserved prefix (Node.ReservedCredentials). Every
// call takes the credential's whole name, prefix included, and refuses a
// name outside the prefix with a *ConfigError. The handle always acts on the
// system store, whatever tenant ctx carries, and checks no permission:
// whoever holds it may use it.
// Each call is recorded on the node's audit trail. While the node is sealed,
// and after it is closed, calls fail with credentials.ErrStoreUnavailable.
type ReservedCredentials struct {
	node   *Node
	prefix string
}

// reservedCredentialCore is what a handle acts on, published with the seal
// subsystem and withdrawn when the node closes.
type reservedCredentialCore struct {
	creds *credentials.CredentialService
	trail audit.AuditLogger
}

// resolve checks name and returns the node's credential core with ctx bound
// to the system tenant. An identity ctx carries keeps its subject, so the
// audit trail names the actor, but not its tenant: a call on the system
// store is recorded for the system tenant.
func (r *ReservedCredentials) resolve(ctx context.Context, name string) (*reservedCredentialCore, context.Context, error) {
	if !strings.HasPrefix(name, r.prefix) {
		return nil, nil, &ConfigError{
			Field:   "ReservedCredentials",
			Message: "credential name " + strconv.Quote(name) + " is not under prefix " + strconv.Quote(r.prefix),
		}
	}
	core := r.node.reservedCore.Load()
	if core == nil || r.node.admittedServices() == nil {
		return nil, nil, credentials.ErrStoreUnavailable
	}
	if id := auth.IdentityFromContext(ctx); id != nil && id.TenantID != tenantid.System {
		system := *id
		system.TenantID = tenantid.System
		ctx = auth.WithIdentity(ctx, &system)
	}
	return core, tenant.WithTenantID(ctx, tenantid.System), nil
}

// Store writes value under name, creating the credential or replacing its
// current value.
func (r *ReservedCredentials) Store(ctx context.Context, name string, value []byte) error {
	core, ctx, err := r.resolve(ctx, name)
	if err != nil {
		return err
	}
	return core.creds.StoreCredential(ctx, name, value)
}

// Retrieve returns name's current value in protected memory. The caller owns
// the buffer and must Destroy it.
func (r *ReservedCredentials) Retrieve(ctx context.Context, name string) (*secure.Buffer, error) {
	core, ctx, err := r.resolve(ctx, name)
	if err != nil {
		return nil, err
	}
	buf, err := core.creds.RetrieveCredentialBuffer(ctx, name)
	core.recordRetrieve(ctx, name, err)
	return buf, err
}

// Rotate replaces name's current value with opts.NewValue and keeps the
// previous one readable for opts.GracePeriod.
func (r *ReservedCredentials) Rotate(ctx context.Context, name string, opts credentials.RotateOptions) (*credentials.RotateResult, error) {
	core, ctx, err := r.resolve(ctx, name)
	if err != nil {
		return nil, err
	}
	return core.creds.RotateCredential(ctx, name, opts)
}

// Delete removes name and all its versions.
func (r *ReservedCredentials) Delete(ctx context.Context, name string) error {
	core, ctx, err := r.resolve(ctx, name)
	if err != nil {
		return err
	}
	return core.creds.DeleteCredential(ctx, name)
}

// recordRetrieve audits a read. The core service records mutations only, and
// no transport's authorization decision stands on the trail for this read.
func (c *reservedCredentialCore) recordRetrieve(ctx context.Context, name string, err error) {
	if c.trail == nil {
		return
	}
	event := audit.AuditEvent{
		TenantID: tenantid.System,
		Resource: "credential:" + name,
		Action:   "retrieve",
		Outcome:  audit.OutcomeSuccess,
	}
	if err != nil {
		event.Outcome = audit.OutcomeFailure
	}
	if id := auth.IdentityFromContext(ctx); id != nil {
		event.Actor = id.Subject
	}
	audit.EmitBestEffort(ctx, c.trail, "credentials", event)
}
