// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package auth

import (
	"context"
	"errors"
	"strconv"
)

// PrincipalKindMetadataKey is the Identity.Metadata key naming the kind of a
// node-minted principal, so the audit trail and the embedded transport can
// tell a tenant service ceremony apart from a delegated or system identity.
const PrincipalKindMetadataKey = "principal_kind"

// TenantServiceCeremonyKind is the PrincipalKindMetadataKey value of the
// identity sdk/go/node Node.TenantServiceContext mints: the node's service
// principal inside one tenant, limited to the ceremony operations (read
// one user by id or email, activate a pending user, record a login).
const TenantServiceCeremonyKind = "tenant-service-ceremony"

// ErrCeremonyOperationRefused is matched (errors.Is) by every refusal of an
// operation outside the tenant service ceremony's fixed set.
var ErrCeremonyOperationRefused = errors.New("auth: operation is not a tenant service ceremony operation")

// CeremonyOperationRefusedError reports that a tenant service ceremony
// identity called an operation outside its fixed set. It matches
// ErrCeremonyOperationRefused under errors.Is.
type CeremonyOperationRefusedError struct {
	// Method is the refused operation.
	Method string
}

// Error names the refused operation.
func (e *CeremonyOperationRefusedError) Error() string {
	return "auth: a tenant service ceremony may not call " + strconv.Quote(e.Method) +
		": only reading a user (GetUser, GetUserByEmail), activating a pending user (ActivatePending) and recording a login (RecordLogin) are allowed"
}

// ErrCeremonyTenantOverridden is the refusal of a tenant service ceremony
// context whose tenant (tenant.FromContext) is no longer the tenant it was
// minted for: the tenant is fixed at mint, and a caller that re-scopes the
// context to another tenant is refused every call.
var ErrCeremonyTenantOverridden = errors.New("auth: tenant service ceremony context names a tenant other than the one it was minted for")

// Unwrap exposes ErrCeremonyOperationRefused.
func (e *CeremonyOperationRefusedError) Unwrap() error { return ErrCeremonyOperationRefused }

// NewTenantServiceCeremony returns the service principal name acting inside
// tenantID, marked as a tenant service ceremony (TenantServiceCeremonyKind).
func NewTenantServiceCeremony(name, tenantID string, perms []string) *Identity {
	id := NewServicePrincipal(name, tenantID, perms)
	id.Metadata[PrincipalKindMetadataKey] = TenantServiceCeremonyKind
	return id
}

// IsTenantServiceCeremony reports whether id is a tenant service ceremony
// identity. The marker only narrows what an identity may do, so a forged
// marker grants nothing.
func IsTenantServiceCeremony(id *Identity) bool {
	return id != nil && id.Metadata[PrincipalKindMetadataKey] == TenantServiceCeremonyKind
}

// ErrCeremonyCheckMissing is the refusal of a tenant service ceremony
// identity whose context carries no ceremony check (WithCeremonyCheck): such
// a context was not minted by the node, so nothing re-verifies its tenant
// and lifetime, and it fails closed.
var ErrCeremonyCheckMissing = errors.New("auth: tenant service ceremony context carries no ceremony check")

// CeremonyCheck re-verifies, on every call, that a tenant service ceremony
// context may still act: within its lifetime and its tenant still active.
// It returns nil to admit the call and the typed refusal otherwise.
type CeremonyCheck func(ctx context.Context) error

type ceremonyCheckKey struct{}

// WithCeremonyCheck returns ctx carrying check, run by the embedded transport
// before every call a tenant service ceremony identity makes.
func WithCeremonyCheck(ctx context.Context, check CeremonyCheck) context.Context {
	return context.WithValue(ctx, ceremonyCheckKey{}, check)
}

// RunCeremonyCheck runs the ceremony check ctx carries, refusing with
// ErrCeremonyCheckMissing when it carries none.
func RunCeremonyCheck(ctx context.Context) error {
	check, _ := ctx.Value(ceremonyCheckKey{}).(CeremonyCheck)
	if check == nil {
		return ErrCeremonyCheckMissing
	}
	return check(ctx)
}
