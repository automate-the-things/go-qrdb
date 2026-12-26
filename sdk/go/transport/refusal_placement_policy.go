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

package transport

import "strconv"

// Structured-refusal reasons of a refused placement policy. Every transport
// carries the reason and its metadata, and a client rebuilds the typed error
// below from them, so errors.As matches the same refusal on every transport.
const (
	// ReasonPlacementPolicyRefused: the policy is malformed, or not signed by
	// the tenant's signer (PlacementPolicyRefusedError).
	ReasonPlacementPolicyRefused = "PLACEMENT_POLICY_REFUSED"
	// ReasonPlacementPolicyEpochConflict: the policy's epoch is not the one
	// after the tenant's current epoch (PlacementPolicyEpochConflictError).
	ReasonPlacementPolicyEpochConflict = "PLACEMENT_POLICY_EPOCH_CONFLICT"
	// ReasonPlacementPolicyTooFewNodes: the policy admits fewer of the
	// cluster's nodes than one group needs (PlacementPolicyTooFewNodesError).
	ReasonPlacementPolicyTooFewNodes = "PLACEMENT_POLICY_TOO_FEW_NODES"
	// ReasonPlacementPolicyTenantMismatch: the policy submitted with a
	// tenant's create names another tenant
	// (PlacementPolicyTenantMismatchError).
	ReasonPlacementPolicyTenantMismatch = "PLACEMENT_POLICY_TENANT_MISMATCH"
)

// Metadata keys of the placement-policy refusals.
const (
	placementMDTenant   = "tenant"
	placementMDEpoch    = "epoch"
	placementMDReason   = "reason"
	placementMDCurrent  = "current"
	placementMDAdmitted = "admitted"
	placementMDNeeded   = "needed"
	placementMDPolicy   = "policy_tenant"
)

// PlacementPolicyRefusedError is a placement policy refused for its signer
// or its form; Reason is the server's stable reason text.
type PlacementPolicyRefusedError struct {
	Tenant string
	Epoch  uint64
	Reason string
}

func (e *PlacementPolicyRefusedError) Error() string {
	return "placement policy for tenant " + e.Tenant + " epoch " + strconv.FormatUint(e.Epoch, 10) + " refused: " + e.Reason
}

// Metadata is the refusal's wire metadata.
func (e *PlacementPolicyRefusedError) Metadata() map[string]string {
	return map[string]string{
		placementMDTenant: e.Tenant,
		placementMDEpoch:  strconv.FormatUint(e.Epoch, 10),
		placementMDReason: e.Reason,
	}
}

// PlacementPolicyRefusedFromMetadata rebuilds a PlacementPolicyRefusedError.
func PlacementPolicyRefusedFromMetadata(md map[string]string) error {
	return &PlacementPolicyRefusedError{
		Tenant: md[placementMDTenant],
		Epoch:  mdUint(md, placementMDEpoch),
		Reason: md[placementMDReason],
	}
}

// PlacementPolicyEpochConflictError is a placement policy whose epoch does
// not follow the tenant's current one; Current is 0 when it has none.
type PlacementPolicyEpochConflictError struct {
	Tenant  string
	Epoch   uint64
	Current uint64
}

func (e *PlacementPolicyEpochConflictError) Error() string {
	return "tenant " + e.Tenant + " is at placement policy epoch " + strconv.FormatUint(e.Current, 10) +
		"; policy for epoch " + strconv.FormatUint(e.Epoch, 10) + " does not follow it"
}

// Metadata is the refusal's wire metadata.
func (e *PlacementPolicyEpochConflictError) Metadata() map[string]string {
	return map[string]string{
		placementMDTenant:  e.Tenant,
		placementMDEpoch:   strconv.FormatUint(e.Epoch, 10),
		placementMDCurrent: strconv.FormatUint(e.Current, 10),
	}
}

// PlacementPolicyEpochConflictFromMetadata rebuilds a
// PlacementPolicyEpochConflictError.
func PlacementPolicyEpochConflictFromMetadata(md map[string]string) error {
	return &PlacementPolicyEpochConflictError{
		Tenant:  md[placementMDTenant],
		Epoch:   mdUint(md, placementMDEpoch),
		Current: mdUint(md, placementMDCurrent),
	}
}

// PlacementPolicyTooFewNodesError is a placement policy that admits fewer of
// the cluster's nodes than one group needs.
type PlacementPolicyTooFewNodesError struct {
	Tenant   string
	Epoch    uint64
	Admitted int
	Needed   int
}

func (e *PlacementPolicyTooFewNodesError) Error() string {
	return "placement policy for tenant " + e.Tenant + " epoch " + strconv.FormatUint(e.Epoch, 10) +
		" admits " + strconv.Itoa(e.Admitted) + " of the cluster's nodes; a group needs " + strconv.Itoa(e.Needed)
}

// Metadata is the refusal's wire metadata.
func (e *PlacementPolicyTooFewNodesError) Metadata() map[string]string {
	return map[string]string{
		placementMDTenant:   e.Tenant,
		placementMDEpoch:    strconv.FormatUint(e.Epoch, 10),
		placementMDAdmitted: strconv.Itoa(e.Admitted),
		placementMDNeeded:   strconv.Itoa(e.Needed),
	}
}

// PlacementPolicyTooFewNodesFromMetadata rebuilds a
// PlacementPolicyTooFewNodesError.
func PlacementPolicyTooFewNodesFromMetadata(md map[string]string) error {
	return &PlacementPolicyTooFewNodesError{
		Tenant:   md[placementMDTenant],
		Epoch:    mdUint(md, placementMDEpoch),
		Admitted: mdInt(md, placementMDAdmitted),
		Needed:   mdInt(md, placementMDNeeded),
	}
}

// PlacementPolicyTenantMismatchError is a policy submitted with Tenant's
// create that names Policy instead.
type PlacementPolicyTenantMismatchError struct {
	Tenant string
	Policy string
}

func (e *PlacementPolicyTenantMismatchError) Error() string {
	return "placement policy names tenant " + e.Policy + ", not " + e.Tenant
}

// Metadata is the refusal's wire metadata.
func (e *PlacementPolicyTenantMismatchError) Metadata() map[string]string {
	return map[string]string{placementMDTenant: e.Tenant, placementMDPolicy: e.Policy}
}

// PlacementPolicyTenantMismatchFromMetadata rebuilds a
// PlacementPolicyTenantMismatchError.
func PlacementPolicyTenantMismatchFromMetadata(md map[string]string) error {
	return &PlacementPolicyTenantMismatchError{Tenant: md[placementMDTenant], Policy: md[placementMDPolicy]}
}

// mdUint reads a decimal metadata value; a missing or malformed one is 0.
func mdUint(md map[string]string, key string) uint64 {
	v, err := strconv.ParseUint(md[key], 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// mdInt reads a decimal metadata value; a missing or malformed one is 0.
func mdInt(md map[string]string, key string) int {
	v, err := strconv.Atoi(md[key])
	if err != nil {
		return 0
	}
	return v
}
