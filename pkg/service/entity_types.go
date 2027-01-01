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

package service

import "time"

// EntityType is a string identifier for a category of entities (e.g., "user", "config").
type EntityType string

// WriteMode controls the durability guarantee for write operations.
type WriteMode uint8

const (
	// WriteSync commits through full Raft quorum consensus.
	WriteSync WriteMode = iota

	// WriteWALDurable is served exactly like WriteSync (see writemode).
	WriteWALDurable

	// WriteBatched batches writes for throughput optimization.
	WriteBatched
)

// PutEntityRequest contains parameters for storing an entity.
type PutEntityRequest struct {
	EntityType  EntityType
	ID          string
	Data        []byte
	Consistency ConsistencyLevel
	WriteMode   WriteMode
	TTL         time.Duration
	ShardID     uint64
}

// PutEntityResponse is returned after a successful entity store.
type PutEntityResponse struct {
	Version   int64
	Revision  int64
	Timestamp int64
}

// GetEntityRequest contains parameters for retrieving an entity.
type GetEntityRequest struct {
	EntityType  EntityType
	ID          string
	Consistency ConsistencyLevel
	ShardID     uint64
	Revision    int64 // optional: read at specific revision (0 = latest)
}

// GetEntityResponse is returned with the retrieved entity data.
type GetEntityResponse struct {
	Data      []byte
	Version   int64
	Revision  int64
	Timestamp int64
}

// DeleteEntityRequest contains parameters for deleting an entity.
type DeleteEntityRequest struct {
	EntityType  EntityType
	ID          string
	Consistency ConsistencyLevel
	WriteMode   WriteMode
	ShardID     uint64
}

// DeleteEntityResponse is returned after a successful entity deletion.
type DeleteEntityResponse struct {
	Deleted  bool
	Revision int64
}

// ListEntitiesRequest contains parameters for listing entities.
type ListEntitiesRequest struct {
	EntityType  EntityType
	Consistency ConsistencyLevel
	PageSize    int32
	PageToken   string
	ShardID     uint64
	Prefix      string // optional prefix filter within entity type
}

// ListEntitiesResponse is returned with a page of entity keys.
type ListEntitiesResponse struct {
	Keys          []string
	NextPageToken string
	TotalCount    int64
}

// EntityKey builds the storage key for an entity: "{entityType}/{id}".
func EntityKey(entityType EntityType, id string) string {
	return string(entityType) + "/" + id
}

// entityPrefix returns the prefix for listing entities of a given type.
func entityPrefix(entityType EntityType) string {
	return string(entityType) + "/"
}
