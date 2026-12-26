//go:build !qrdb_vector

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

package main

import (
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// VectorBinding is a stub that returns FeatureDisabledError for all
// methods when the vector feature is not compiled in.
type VectorBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewVectorBinding creates a new VectorBinding backed by the given connection.
func NewVectorBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *VectorBinding {
	return &VectorBinding{logger: log, conn: conn}
}

// CreateNamespace returns a FeatureDisabledError.
func (b *VectorBinding) CreateNamespace(_ string, _ *transport.CreateNamespaceRequest) (*transport.CreateNamespaceResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// DeleteNamespace returns a FeatureDisabledError.
func (b *VectorBinding) DeleteNamespace(_ string, _ *transport.DeleteNamespaceRequest) (*transport.DeleteNamespaceResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// ListNamespaces returns a FeatureDisabledError.
func (b *VectorBinding) ListNamespaces(_ string, _ *transport.ListNamespacesRequest) (*transport.ListNamespacesResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// GetNamespaceInfo returns a FeatureDisabledError.
func (b *VectorBinding) GetNamespaceInfo(_ string, _ *transport.GetNamespaceInfoRequest) (*transport.GetNamespaceInfoResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// UpsertVector returns a FeatureDisabledError.
func (b *VectorBinding) UpsertVector(_ string, _ *transport.UpsertVectorRequest) (*transport.UpsertVectorResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// GetVector returns a FeatureDisabledError.
func (b *VectorBinding) GetVector(_ string, _ *transport.GetVectorRequest) (*transport.GetVectorResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// DeleteVector returns a FeatureDisabledError.
func (b *VectorBinding) DeleteVector(_ string, _ *transport.DeleteVectorRequest) (*transport.DeleteVectorResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// BatchUpsert returns a FeatureDisabledError.
func (b *VectorBinding) BatchUpsert(_ string, _ *transport.BatchUpsertRequest) (*transport.BatchUpsertResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// BatchDeleteVectors returns a FeatureDisabledError.
func (b *VectorBinding) BatchDeleteVectors(_ string, _ *transport.BatchDeleteVectorsRequest) (*transport.BatchDeleteVectorsResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// ListVectors returns a FeatureDisabledError.
func (b *VectorBinding) ListVectors(_ string, _ *transport.ListVectorsRequest) (*transport.ListVectorsResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// UpdateMetadata returns a FeatureDisabledError.
func (b *VectorBinding) UpdateMetadata(_ string, _ *transport.UpdateVectorMetadataRequest) (*transport.UpdateVectorMetadataResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// SearchSimilar returns a FeatureDisabledError.
func (b *VectorBinding) SearchSimilar(_ string, _ *transport.SearchSimilarRequest) (*transport.SearchSimilarResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// SearchByMetadata returns a FeatureDisabledError.
func (b *VectorBinding) SearchByMetadata(_ string, _ *transport.SearchByMetadataRequest) (*transport.SearchByMetadataResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// HybridSearch returns a FeatureDisabledError.
func (b *VectorBinding) HybridSearch(_ string, _ *transport.HybridSearchRequest) (*transport.HybridSearchResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// SearchByID returns a FeatureDisabledError.
func (b *VectorBinding) SearchByID(_ string, _ *transport.SearchByIDRequest) (*transport.SearchByIDResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// RebuildIndex returns a FeatureDisabledError.
func (b *VectorBinding) RebuildIndex(_ string, _ *transport.RebuildIndexRequest) (*transport.RebuildIndexResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// GetRebuildProgress returns a FeatureDisabledError.
func (b *VectorBinding) GetRebuildProgress(_ string, _ *transport.GetRebuildProgressRequest) (*transport.GetRebuildProgressResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// GetIndexStats returns a FeatureDisabledError.
func (b *VectorBinding) GetIndexStats(_ string, _ *transport.GetIndexStatsRequest) (*transport.GetIndexStatsResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// CompactNamespace returns a FeatureDisabledError.
func (b *VectorBinding) CompactNamespace(_ string, _ *transport.CompactNamespaceRequest) (*transport.CompactNamespaceResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}

// GetCompactionProgress returns a FeatureDisabledError.
func (b *VectorBinding) GetCompactionProgress(_ string, _ *transport.GetCompactionProgressRequest) (*transport.GetCompactionProgressResponse, error) {
	return nil, &FeatureDisabledError{Feature: "vector"}
}
