// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// PolicyBinding exposes the caller's tenant ABAC policy documents to the
// desktop GUI over cl.ABACPolicies(), the same operations the REST client
// reaches through /v1/abac/policies.
type PolicyBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewPolicyBinding creates a PolicyBinding.
func NewPolicyBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *PolicyBinding {
	return &PolicyBinding{logger: log, conn: conn}
}

// List returns every policy document of the caller's tenant, sorted by name.
func (b *PolicyBinding) List() ([]*abac.Policy, error) {
	b.logger.Debug("List called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	resp, err := cl.ABACPolicies().ListABACPolicies(context.Background(), &transport.ABACPolicyListRequest{})
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	b.logger.Debug("List completed", "count", len(resp.Policies))
	if resp.Policies == nil {
		return []*abac.Policy{}, nil
	}
	return resp.Policies, nil
}

// Get returns one policy document by name.
func (b *PolicyBinding) Get(name string) (*abac.Policy, error) {
	b.logger.Debug("Get called", "name", name)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Get failed", "error", err)
		return nil, err
	}
	p, err := cl.ABACPolicies().GetABACPolicy(context.Background(), &transport.ABACPolicyRequest{Name: name})
	if err != nil {
		b.logger.Error("Get failed", "name", name, "error", err)
		return nil, err
	}
	b.logger.Debug("Get completed", "name", name)
	return p, nil
}

// Create stores a new policy document and returns it as stored.
func (b *PolicyBinding) Create(policy *abac.Policy) (*abac.Policy, error) {
	b.logger.Debug("Create called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	if policy == nil {
		err := &InvalidInputError{Field: "policy", Reason: "is required"}
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	p, err := cl.ABACPolicies().CreateABACPolicy(context.Background(), policy)
	if err != nil {
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Create completed")
	return p, nil
}

// Update replaces the document of the policy called name. The document's
// metadata.name must be name: a rename is refused rather than applied to
// another policy.
func (b *PolicyBinding) Update(name string, policy *abac.Policy) (*abac.Policy, error) {
	b.logger.Debug("Update called", "name", name)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Update failed", "error", err)
		return nil, err
	}
	if policy == nil {
		err := &InvalidInputError{Field: "policy", Reason: "is required"}
		b.logger.Error("Update failed", "name", name, "error", err)
		return nil, err
	}
	if policy.Metadata.Name != name {
		err := &InvalidInputError{Field: "metadata.name", Reason: "must equal the policy being updated"}
		b.logger.Error("Update failed", "name", name, "error", err)
		return nil, err
	}
	p, err := cl.ABACPolicies().UpdateABACPolicy(context.Background(), policy)
	if err != nil {
		b.logger.Error("Update failed", "name", name, "error", err)
		return nil, err
	}
	b.logger.Debug("Update completed", "name", name)
	return p, nil
}

// Delete removes one policy by name.
func (b *PolicyBinding) Delete(name string) error {
	b.logger.Debug("Delete called", "name", name)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Delete failed", "error", err)
		return err
	}
	if err := cl.ABACPolicies().DeleteABACPolicy(context.Background(), &transport.ABACPolicyRequest{Name: name}); err != nil {
		b.logger.Error("Delete failed", "name", name, "error", err)
		return err
	}
	b.logger.Debug("Delete completed", "name", name)
	return nil
}

// InvalidInputError is returned by a desktop binding when an argument is
// missing or malformed before any request reaches the server.
type InvalidInputError struct {
	Field  string
	Reason string
}

func (e *InvalidInputError) Error() string {
	return "invalid " + e.Field + ": " + e.Reason
}
