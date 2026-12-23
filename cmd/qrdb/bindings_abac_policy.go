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

// ABACPolicyBinding exposes ABAC policy management to the Wails frontend.
// Each method is the desktop twin of one /v1/abac/policies route and goes
// through the connected client's ABACPolicyClient, so the server applies
// the same validation, tenant scoping and permission checks. An empty
// tenantID is the caller's own tenant.
type ABACPolicyBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewABACPolicyBinding creates an ABACPolicyBinding backed by the given
// connection.
func NewABACPolicyBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *ABACPolicyBinding {
	return &ABACPolicyBinding{logger: log, conn: conn}
}

// Create validates and stores a new policy and returns the stored document.
func (b *ABACPolicyBinding) Create(policy *sdk.ABACPolicy) (*sdk.ABACPolicy, error) {
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	stored, err := cl.ABACPolicies().CreateABACPolicy(context.Background(), policy)
	if err != nil {
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	return stored, nil
}

// Get returns one stored policy.
func (b *ABACPolicyBinding) Get(tenantID, name string) (*sdk.ABACPolicy, error) {
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Get failed", "error", err)
		return nil, err
	}
	p, err := cl.ABACPolicies().GetABACPolicy(context.Background(),
		&transport.ABACPolicyRequest{TenantID: tenantID, Name: name})
	if err != nil {
		b.logger.Error("Get failed", "name", name, "error", err)
		return nil, err
	}
	return p, nil
}

// List returns one page of the tenant's policies. A pageSize of 0 is the
// server default and an empty pageToken the first page.
func (b *ABACPolicyBinding) List(tenantID string, pageSize int32, pageToken string) (*transport.ABACPolicyListResponse, error) {
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	resp, err := cl.ABACPolicies().ListABACPolicies(context.Background(),
		&transport.ABACPolicyListRequest{TenantID: tenantID, PageSize: pageSize, PageToken: pageToken})
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	return resp, nil
}

// Update replaces an existing policy's document and returns the stored one.
func (b *ABACPolicyBinding) Update(policy *sdk.ABACPolicy) (*sdk.ABACPolicy, error) {
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Update failed", "error", err)
		return nil, err
	}
	stored, err := cl.ABACPolicies().UpdateABACPolicy(context.Background(), policy)
	if err != nil {
		b.logger.Error("Update failed", "error", err)
		return nil, err
	}
	return stored, nil
}

// Delete removes a policy.
func (b *ABACPolicyBinding) Delete(tenantID, name string) error {
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Delete failed", "error", err)
		return err
	}
	if err := cl.ABACPolicies().DeleteABACPolicy(context.Background(),
		&transport.ABACPolicyRequest{TenantID: tenantID, Name: name}); err != nil {
		b.logger.Error("Delete failed", "name", name, "error", err)
		return err
	}
	return nil
}
