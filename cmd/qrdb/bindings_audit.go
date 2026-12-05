// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// AuditBinding exposes compliance-grade audit event querying to the Wails
// frontend, mirroring the SDK AuditClient. Requires the "audit:query"
// permission on the active connection.
type AuditBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewAuditBinding creates a new AuditBinding backed by the given connection.
func NewAuditBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *AuditBinding {
	return &AuditBinding{logger: log, conn: conn}
}

// Query returns a paginated page of audit events matching the filter.
// Returns AuditClientUnavailableError when the active transport does not
// expose an audit client (unsupported transport or no audit logger
// configured on the server side).
func (b *AuditBinding) Query(f *transport.AuditFilter) (*transport.AuditPage, error) {
	b.logger.Debug("Query called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Query failed", "error", err)
		return nil, err
	}
	ac := cl.Audit()
	if ac == nil {
		b.logger.Error("Query failed", "error", "no audit client available")
		return nil, &AuditClientUnavailableError{}
	}
	page, err := ac.QueryAudit(context.Background(), *f)
	if err != nil {
		b.logger.Error("Query failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Query completed", "count", len(page.Events))
	return page, nil
}

// VerifyChain verifies the node's local audit hash chain across the active
// file and every rotation archive. Verified == false in the result is a
// tamper verdict, not an error; an error means the walk could not run.
// Returns AuditClientUnavailableError when the active transport does not
// expose an audit client.
func (b *AuditBinding) VerifyChain() (*transport.AuditVerifyResult, error) {
	b.logger.Debug("VerifyChain called")
	ac, err := b.auditClient("VerifyChain")
	if err != nil {
		return nil, err
	}
	res, err := ac.VerifyChain(context.Background())
	if err != nil {
		b.logger.Error("VerifyChain failed", "error", err)
		return nil, err
	}
	b.logger.Debug("VerifyChain completed", "verified", res.Verified)
	return res, nil
}

// VerifyReplicatedChain verifies the hash-chain continuity of the
// cluster-wide replicated audit chain for tenantID (empty means the
// caller's own tenant). Returns AuditClientUnavailableError when the active
// transport does not expose an audit client.
func (b *AuditBinding) VerifyReplicatedChain(tenantID string) (*transport.ChainContinuityResult, error) {
	b.logger.Debug("VerifyReplicatedChain called", "tenant", tenantID)
	ac, err := b.auditClient("VerifyReplicatedChain")
	if err != nil {
		return nil, err
	}
	res, err := ac.VerifyReplicatedChain(context.Background(), tenantID)
	if err != nil {
		b.logger.Error("VerifyReplicatedChain failed", "error", err)
		return nil, err
	}
	b.logger.Debug("VerifyReplicatedChain completed", "verified", res.Verified)
	return res, nil
}

// auditClient resolves the active connection's audit client, logging the
// failure under op.
func (b *AuditBinding) auditClient(op string) (transport.AuditClient, error) {
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error(op+" failed", "error", err)
		return nil, err
	}
	ac := cl.Audit()
	if ac == nil {
		b.logger.Error(op+" failed", "error", "no audit client available")
		return nil, &AuditClientUnavailableError{}
	}
	return ac, nil
}
