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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/service"

// ---------------------------------------------------------------------------
// Entity request/response types (service layer)
// ---------------------------------------------------------------------------

// PutEntityRequest is the request for a KV put operation.
type PutEntityRequest = service.PutEntityRequest

// PutEntityResponse is the response for a KV put operation.
type PutEntityResponse = service.PutEntityResponse

// GetEntityRequest is the request for a KV get operation.
type GetEntityRequest = service.GetEntityRequest

// GetEntityResponse is the response for a KV get operation.
type GetEntityResponse = service.GetEntityResponse

// DeleteEntityRequest is the request for a KV delete operation.
type DeleteEntityRequest = service.DeleteEntityRequest

// DeleteEntityResponse is the response for a KV delete operation.
type DeleteEntityResponse = service.DeleteEntityResponse

// ListEntitiesRequest is the request for a KV list operation.
type ListEntitiesRequest = service.ListEntitiesRequest

// ListEntitiesResponse is the response for a KV list operation.
type ListEntitiesResponse = service.ListEntitiesResponse

// ---------------------------------------------------------------------------
// Admin shard/topology request/response types (service layer)
// ---------------------------------------------------------------------------

// StartShardRequest is the request to start a shard.
type StartShardRequest = service.StartShardRequest

// ShardStateResponse reports the state of a shard.
type ShardStateResponse = service.ShardStateResponse

// TopologyResponse reports the cluster topology.
type TopologyResponse = service.TopologyResponse

// ---------------------------------------------------------------------------
// Service errors
// ---------------------------------------------------------------------------

// KeyNotFoundError is returned when a requested key does not exist.
type KeyNotFoundError = service.KeyNotFoundError
