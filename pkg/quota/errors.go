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

package quota

import (
	"errors"
	"strconv"
)

// ErrNilChecker is returned when a nil Checker is used where a valid
// Checker is required.
var ErrNilChecker = errors.New("quota: nil checker")

// ErrNilQuotaFunc is returned when a nil quota-lookup function is passed to
// NewAccountant.
var ErrNilQuotaFunc = errors.New("quota: nil quota function")

// ErrNilFlushFunc is returned when a nil flush function is passed to
// NewAccountant.
var ErrNilFlushFunc = errors.New("quota: nil flush function")

// ErrNilAccountant is returned when a nil Accountant is passed to
// NewReconciler.
var ErrNilAccountant = errors.New("quota: nil accountant")

// ErrNilTenantLister is returned when a nil tenant-enumeration function is
// passed to NewReconciler.
var ErrNilTenantLister = errors.New("quota: nil tenant lister")

// ErrNilUsageSetter is returned when a nil usage-setter function is passed to
// NewReconciler.
var ErrNilUsageSetter = errors.New("quota: nil usage setter")

// ExceededError is returned when a tenant attempts to create a resource
// that would exceed their configured quota limit.
type ExceededError struct {
	TenantID string
	Resource Resource
	Current  int64
	Limit    int64
}

// Error returns a human-readable description of the quota violation.
func (e *ExceededError) Error() string {
	return "quota: exceeded for tenant " + e.TenantID +
		": " + e.Resource.String() +
		" at " + strconv.FormatInt(e.Current, 10) +
		"/" + strconv.FormatInt(e.Limit, 10)
}

// InvalidResourceError is returned when an unknown resource type is
// queried for its quota limit.
type InvalidResourceError struct {
	Resource Resource
}

// Error returns a human-readable description of the unknown resource.
func (e *InvalidResourceError) Error() string {
	return "quota: unknown resource type: " + strconv.Itoa(int(e.Resource))
}

// EntitlementError is returned when a tenant's plan does not permit a
// requested isolation mode or dedicated-storage feature. Exactly one of Mode
// or Feature is set, identifying which entitlement was denied.
type EntitlementError struct {
	TenantID string
	// Mode is the denied isolation mode (set for CheckIsolation denials).
	Mode string
	// Feature is the denied feature name (set for CheckFeature denials).
	Feature string
}

// Error returns a human-readable description of the entitlement violation.
func (e *EntitlementError) Error() string {
	if e.Feature != "" {
		return "quota: tenant " + e.TenantID + " is not entitled to feature: " + e.Feature
	}
	return "quota: tenant " + e.TenantID + " is not entitled to isolation mode: " + e.Mode
}

// UnregisteredCounterError is returned when a counter function has not
// been registered for the requested resource type.
type UnregisteredCounterError struct {
	Resource Resource
}

// Error returns a human-readable description of the missing counter.
func (e *UnregisteredCounterError) Error() string {
	return "quota: no counter registered for resource: " + e.Resource.String()
}

// errNegativeCount is the cause of a *CountUnavailableError for a count that
// answered a number below zero.
var errNegativeCount = errors.New("quota: the count is below zero")

// DuplicateDimensionError is returned when a dimension's name is declared a
// second time or, with Count set, when one owner adds a second count to a
// dimension.
type DuplicateDimensionError struct {
	Name string
	// Owner is who declared the name, or added the count, first. It is empty
	// for go-qrdb itself.
	Owner string
	Count bool
}

// Error returns a human-readable description of the second declaration.
func (e *DuplicateDimensionError) Error() string {
	if e.Count {
		return "quota: dimension " + strconv.Quote(e.Name) + " has a count of " + dimensionOwner(e.Owner) + " already"
	}
	return "quota: dimension " + strconv.Quote(e.Name) + " is declared already by " + dimensionOwner(e.Owner)
}

// DimensionNameError is returned for a declaration of a dimension, or of a
// count, that its owner cannot make under that name.
type DimensionNameError struct {
	// Owner is who made the declaration. It is empty for go-qrdb itself, and
	// for a caller that named no owner.
	Owner  string
	Name   string
	Reason string
}

// Error returns a human-readable description of the refused declaration.
func (e *DimensionNameError) Error() string {
	return "quota: dimension " + strconv.Quote(e.Name) + " of " + dimensionOwner(e.Owner) + " is refused: " + e.Reason
}

// UnknownDimensionError is returned for a value of a dimension that nobody
// registered.
type UnknownDimensionError struct {
	Name string
}

// Error returns a human-readable description of the unknown dimension.
func (e *UnknownDimensionError) Error() string {
	return "quota: unknown dimension: " + strconv.Quote(e.Name)
}

// UnlimitedDimensionError is returned for a limit on, or a count of, a
// dimension whose use is recorded and never limited.
type UnlimitedDimensionError struct {
	Name string
}

// Error returns a human-readable description of the refused limit or count.
func (e *UnlimitedDimensionError) Error() string {
	return "quota: dimension " + strconv.Quote(e.Name) + " is recorded and takes no limit and no count"
}

// RegistryClosedError is returned for a declaration after the node's start.
type RegistryClosedError struct {
	// Owner is who made the declaration.
	Owner string
}

// Error returns a human-readable description of the late declaration.
func (e *RegistryClosedError) Error() string {
	return "quota: dimensions are declared before the node starts: refused for " + dimensionOwner(e.Owner)
}

// CountUnavailableError is returned when a count of a tenant's present use of
// a dimension gives no usable number.
type CountUnavailableError struct {
	TenantID string
	Name     string
	// Owner is whose count failed.
	Owner string
	Err   error
}

// Error returns a human-readable description of the failed count.
func (e *CountUnavailableError) Error() string {
	return "quota: the use of dimension " + strconv.Quote(e.Name) + " by tenant " + e.TenantID +
		" is not available from " + dimensionOwner(e.Owner) + ": " + e.Err.Error()
}

// Unwrap returns the failure of the count.
func (e *CountUnavailableError) Unwrap() error {
	return e.Err
}

// dimensionOwner names the owner of a dimension for a person.
func dimensionOwner(owner string) string {
	if owner == "" {
		return "go-qrdb"
	}
	return strconv.Quote(owner)
}

// The reasons of the quota refusals a server puts on the wire, so a remote
// client rebuilds the typed error rather than a bare status.
const (
	// ReasonQuotaExceeded is the reason of an *ExceededError.
	ReasonQuotaExceeded = "QUOTA_EXCEEDED"
	// ReasonEntitlementDenied is the reason of an *EntitlementError.
	ReasonEntitlementDenied = "ENTITLEMENT_DENIED"
)

// The metadata names of the quota refusals.
const (
	metadataTenantID = "tenant_id"
	metadataResource = "resource"
	metadataCurrent  = "current"
	metadataLimit    = "limit"
	metadataMode     = "mode"
	metadataFeature  = "feature"
)

// Metadata encodes the refusal for the wire: the resource as its decimal
// number, the usage and the limit as decimals.
func (e *ExceededError) Metadata() map[string]string {
	return map[string]string{
		metadataTenantID: e.TenantID,
		metadataResource: strconv.Itoa(int(e.Resource)),
		metadataCurrent:  strconv.FormatInt(e.Current, 10),
		metadataLimit:    strconv.FormatInt(e.Limit, 10),
	}
}

// ExceededFromMetadata rebuilds the error Metadata encoded. A missing or
// malformed number decodes as zero.
func ExceededFromMetadata(md map[string]string) *ExceededError {
	return &ExceededError{
		TenantID: md[metadataTenantID],
		Resource: Resource(intFromMetadata(md, metadataResource)),
		Current:  intFromMetadata(md, metadataCurrent),
		Limit:    intFromMetadata(md, metadataLimit),
	}
}

// Metadata encodes the refusal for the wire.
func (e *EntitlementError) Metadata() map[string]string {
	return map[string]string{
		metadataTenantID: e.TenantID,
		metadataMode:     e.Mode,
		metadataFeature:  e.Feature,
	}
}

// EntitlementFromMetadata rebuilds the error Metadata encoded.
func EntitlementFromMetadata(md map[string]string) *EntitlementError {
	return &EntitlementError{
		TenantID: md[metadataTenantID],
		Mode:     md[metadataMode],
		Feature:  md[metadataFeature],
	}
}

// intFromMetadata decodes the decimal under name, or zero when it is missing
// or malformed.
func intFromMetadata(md map[string]string, name string) int64 {
	n, err := strconv.ParseInt(md[name], 10, 64)
	if err != nil {
		return 0
	}
	return n
}
