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
	"errors"
	"strconv"
)

// PrincipalKindMetadataKey is the Identity.Metadata key naming the kind of a
// node-minted principal, so the audit trail and the embedded transport can
// tell a tenant service ceremony apart from a delegated or system identity.
const PrincipalKindMetadataKey = "principal_kind"

// TenantServiceCeremonyKind is the PrincipalKindMetadataKey value of the
// identity sdk/go/node Node.TenantServiceContext mints: the node's service
// principal inside one tenant, limited to the ceremony operations (read a
// user, activate a pending user, record an authentication).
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
		": only reading a user, activating a pending user and recording an authentication are allowed"
}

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
