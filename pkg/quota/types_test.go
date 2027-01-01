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
	"strings"
	"testing"
)

// --- Resource.String() ---

func TestResourceStringKnownValues(t *testing.T) {
	tests := []struct {
		resource Resource
		want     string
	}{
		{ResourceDatabases, "databases"},
		{ResourceRaftGroups, "raft_groups"},
		{ResourceCollections, "collections"},
		{ResourceKeys, "keys"},
		{ResourceStorageBytes, "storage_bytes"},
		{ResourceUsers, "users"},
		{ResourceRoles, "roles"},
		{ResourceCertificates, "certificates"},
		{ResourceBackups, "backups"},
		{ResourceVectorDims, "vector_dims"},
		{ResourceTSMetrics, "ts_metrics"},
	}
	for _, tc := range tests {
		got := tc.resource.String()
		if got != tc.want {
			t.Errorf("Resource(%d).String() = %q, want %q", int(tc.resource), got, tc.want)
		}
	}
}

// --- Replica resources (Phase 4c-1a) ---

func TestReplicaResourceStrings(t *testing.T) {
	if got := ResourceReplicasPerGroup.String(); got != "replicas_per_group" {
		t.Errorf("ResourceReplicasPerGroup.String() = %q, want %q", got, "replicas_per_group")
	}
	if got := ResourceTotalReplicas.String(); got != "total_replicas" {
		t.Errorf("ResourceTotalReplicas.String() = %q, want %q", got, "total_replicas")
	}
}

func TestReplicaResourceLimits(t *testing.T) {
	q := &Quotas{MaxReplicasPerGroup: new(int64(3)), MaxTotalReplicas: new(int64(9))}
	if got, err := q.Limit(ResourceReplicasPerGroup); err != nil || got != 3 {
		t.Errorf("Limit(ResourceReplicasPerGroup) = %d, %v; want 3, nil", got, err)
	}
	if got, err := q.Limit(ResourceTotalReplicas); err != nil || got != 9 {
		t.Errorf("Limit(ResourceTotalReplicas) = %d, %v; want 9, nil", got, err)
	}
}

// TestReplicasPerGroupCurrentUsageAlwaysZero verifies the per-group cap resource
// reports zero current usage (it is a per-request cap, not a cumulative counter)
// and that its setter is a no-op.
func TestReplicasPerGroupCurrentUsageAlwaysZero(t *testing.T) {
	q := &Quotas{}
	if got, err := q.CurrentUsage(ResourceReplicasPerGroup); err != nil || got != 0 {
		t.Errorf("CurrentUsage(ResourceReplicasPerGroup) = %d, %v; want 0, nil", got, err)
	}
	if err := q.SetCurrentUsage(ResourceReplicasPerGroup, 7); err != nil {
		t.Errorf("SetCurrentUsage(ResourceReplicasPerGroup) error = %v", err)
	}
	if got, err := q.CurrentUsage(ResourceReplicasPerGroup); err != nil || got != 0 {
		t.Errorf("CurrentUsage(ResourceReplicasPerGroup) after set = %d, %v; want 0, nil (no-op)", got, err)
	}
}

// TestTotalReplicasCurrentUsageRoundTrip verifies the aggregate-budget counter
// behaves like a normal cumulative resource.
func TestTotalReplicasCurrentUsageRoundTrip(t *testing.T) {
	q := &Quotas{}
	if err := q.SetCurrentUsage(ResourceTotalReplicas, 5); err != nil {
		t.Fatalf("SetCurrentUsage(ResourceTotalReplicas): %v", err)
	}
	if got, err := q.CurrentUsage(ResourceTotalReplicas); err != nil || got != 5 {
		t.Errorf("CurrentUsage(ResourceTotalReplicas) = %d, %v; want 5, nil", got, err)
	}
	if q.CurrentTotalReplicas != 5 {
		t.Errorf("CurrentTotalReplicas field = %d, want 5", q.CurrentTotalReplicas)
	}
}

func TestResourceStringUnknownValue(t *testing.T) {
	r := Resource(999)
	got := r.String()
	if !strings.Contains(got, "unknown") {
		t.Errorf("Resource(999).String() = %q, want it to contain %q", got, "unknown")
	}
	if !strings.Contains(got, "999") {
		t.Errorf("Resource(999).String() = %q, want it to contain %q", got, "999")
	}
}

// --- Quotas.Limit() ---

func TestQuotasLimitReturnsCorrectFieldForEachResource(t *testing.T) {
	q := &Quotas{
		MaxDatabases:    new(int64(1)),
		MaxRaftGroups:   new(int64(2)),
		MaxCollections:  new(int64(3)),
		MaxKeys:         new(int64(4)),
		MaxStorageBytes: new(int64(5)),
		MaxUsers:        new(int64(6)),
		MaxRoles:        new(int64(7)),
		MaxCertificates: new(int64(8)),
		MaxBackups:      new(int64(9)),
		MaxVectorDims:   new(int64(10)),
		MaxTSMetrics:    new(int64(11)),
	}
	tests := []struct {
		resource Resource
		want     int64
	}{
		{ResourceDatabases, 1},
		{ResourceRaftGroups, 2},
		{ResourceCollections, 3},
		{ResourceKeys, 4},
		{ResourceStorageBytes, 5},
		{ResourceUsers, 6},
		{ResourceRoles, 7},
		{ResourceCertificates, 8},
		{ResourceBackups, 9},
		{ResourceVectorDims, 10},
		{ResourceTSMetrics, 11},
	}
	for _, tc := range tests {
		got, err := q.Limit(tc.resource)
		if err != nil {
			t.Errorf("Quotas.Limit(%v) returned unexpected error: %v", tc.resource, err)
			continue
		}
		if got != tc.want {
			t.Errorf("Quotas.Limit(%v) = %d, want %d", tc.resource, got, tc.want)
		}
	}
}

func TestQuotasLimitUnknownResourceReturnsError(t *testing.T) {
	q := &Quotas{}
	_, err := q.Limit(Resource(999))
	if err == nil {
		t.Fatal("Quotas.Limit(unknown) expected error, got nil")
	}
	if _, ok := err.(*InvalidResourceError); !ok {
		t.Errorf("Quotas.Limit(unknown) error type = %T, want *InvalidResourceError", err)
	}
}

// --- Quotas.CurrentUsage() ---

func TestQuotasCurrentUsageReturnsCorrectFieldForEachResource(t *testing.T) {
	q := &Quotas{
		CurrentDatabases:    1,
		CurrentRaftGroups:   2,
		CurrentCollections:  3,
		CurrentKeys:         4,
		CurrentStorageBytes: 5,
		CurrentUsers:        6,
		CurrentRoles:        7,
		CurrentCertificates: 8,
		CurrentBackups:      9,
		CurrentVectorDims:   10,
		CurrentTSMetrics:    11,
	}
	tests := []struct {
		resource Resource
		want     int64
	}{
		{ResourceDatabases, 1},
		{ResourceRaftGroups, 2},
		{ResourceCollections, 3},
		{ResourceKeys, 4},
		{ResourceStorageBytes, 5},
		{ResourceUsers, 6},
		{ResourceRoles, 7},
		{ResourceCertificates, 8},
		{ResourceBackups, 9},
		{ResourceVectorDims, 10},
		{ResourceTSMetrics, 11},
	}
	for _, tc := range tests {
		got, err := q.CurrentUsage(tc.resource)
		if err != nil {
			t.Errorf("Quotas.CurrentUsage(%v) returned unexpected error: %v", tc.resource, err)
			continue
		}
		if got != tc.want {
			t.Errorf("Quotas.CurrentUsage(%v) = %d, want %d", tc.resource, got, tc.want)
		}
	}
}

func TestQuotasCurrentUsageUnknownResourceReturnsError(t *testing.T) {
	q := &Quotas{}
	_, err := q.CurrentUsage(Resource(999))
	if err == nil {
		t.Fatal("Quotas.CurrentUsage(unknown) expected error, got nil")
	}
	if _, ok := err.(*InvalidResourceError); !ok {
		t.Errorf("error type = %T, want *InvalidResourceError", err)
	}
}

// --- Quotas.SetCurrentUsage() ---

func TestQuotasSetCurrentUsageRoundTrip(t *testing.T) {
	resources := []Resource{
		ResourceDatabases, ResourceRaftGroups, ResourceCollections, ResourceKeys,
		ResourceStorageBytes, ResourceUsers, ResourceRoles, ResourceCertificates,
		ResourceBackups, ResourceVectorDims, ResourceTSMetrics,
	}
	for _, r := range resources {
		q := &Quotas{}
		if err := q.SetCurrentUsage(r, 42); err != nil {
			t.Errorf("SetCurrentUsage(%v, 42) unexpected error: %v", r, err)
			continue
		}
		got, err := q.CurrentUsage(r)
		if err != nil {
			t.Errorf("CurrentUsage(%v) after set unexpected error: %v", r, err)
			continue
		}
		if got != 42 {
			t.Errorf("CurrentUsage(%v) = %d after SetCurrentUsage(42), want 42", r, got)
		}
	}
}

func TestQuotasSetCurrentUsageClampNegativeToZero(t *testing.T) {
	q := &Quotas{}
	if err := q.SetCurrentUsage(ResourceKeys, -5); err != nil {
		t.Fatalf("SetCurrentUsage(ResourceKeys, -5) unexpected error: %v", err)
	}
	got, _ := q.CurrentUsage(ResourceKeys)
	if got != 0 {
		t.Errorf("SetCurrentUsage with negative value = %d, want 0 (clamped)", got)
	}
}

func TestQuotasSetCurrentUsageUnknownResourceReturnsError(t *testing.T) {
	q := &Quotas{}
	err := q.SetCurrentUsage(Resource(999), 10)
	if err == nil {
		t.Fatal("SetCurrentUsage(unknown) expected error, got nil")
	}
	if _, ok := err.(*InvalidResourceError); !ok {
		t.Errorf("error type = %T, want *InvalidResourceError", err)
	}
}
