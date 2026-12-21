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

package database

import (
	"fmt"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// SetLocalNode records the identity this node is known by in the cluster:
// its Raft address, the form a placement replica's NodeID takes. A database
// whose backend is not raft is held on one node (OD-2): its catalog record
// names the node that created it (DatabaseMeta.OwnerNode), only that node
// opens its store, and every other node answers its lookups with a
// *placement.NotAReplicaError naming the owner, which each transport's
// replica forwarding acts on. An empty identity -- a standalone node --
// records no owner, and a record without one opens on any node.
//
// It is set once, before the catalog is attached and the recorded databases
// are opened (OpenAll).
func (m *Manager) SetLocalNode(id string) {
	m.localNode.Store(&id)
}

// LocalNode returns the identity SetLocalNode recorded, or "" when none was.
func (m *Manager) LocalNode() string {
	if id := m.localNode.Load(); id != nil {
		return *id
	}
	return ""
}

// ownerFor returns the node a database created here from cfg is recorded as
// held by: this one, for a database that is not raft-placed. A raft-placed
// database -- backend raft, or any backend with a Raft config, whose shard
// stores in it -- has none, since its placement names its replicas; neither
// has a provisioned one (provisioned), which every node creates and holds for
// itself from its own configuration, so each node serves it.
//
// A provisioned object-storage database is the exception: its backend has a
// single writer, so the first node to provision it records itself as the
// owner and every other node provisioning the same name finds that record
// held elsewhere (*placement.NotAReplicaError) rather than writing the same
// provider namespace.
func (m *Manager) ownerFor(cfg DatabaseConfig, provisioned bool) string {
	if cfg.Backend == BackendRaft || cfg.Raft != nil {
		return ""
	}
	if provisioned && cfg.Backend != BackendObjstore {
		return ""
	}
	// The system database lives on the replicated fallback store every node
	// holds, whatever binding factory the node runs (one that is not a
	// RecordBindingResolver says nothing about it): pinning it to the node
	// that provisioned it first refuses it on every other node, which then
	// cannot start.
	if tenantid.IsSystem(cfg.TenantID) && cfg.Name == tenantid.System {
		return ""
	}
	// A database the node's binding factory does not materialize in a store
	// of its own (the system database, a tenant home, a database of a
	// tenant the factory leaves to the fallback store) is served from the
	// replicated fallback store, which every node holds: pinning it to the
	// creating node would refuse it on every other replica.
	if resolver, ok := m.factory.(RecordBindingResolver); ok {
		if b, err := resolver.RecordBinding(cfg); err == nil && b == nil {
			return ""
		}
	}
	return m.LocalNode()
}

// singleWriterRefusal refuses a single-writer backend (objstore) on a
// clustered node when the database has no owning node: every node would
// open, and write, one provider namespace. A standalone node (no
// SetLocalNode) is the only writer and is never refused; a record owned by
// another node is skipped before this (ownerRefusal).
func (m *Manager) singleWriterRefusal(name string, backend BackendType, ownerNode string) error {
	if backend != BackendObjstore || ownerNode != "" || m.LocalNode() == "" {
		return nil
	}
	return &SingleWriterBackendError{Name: name, Backend: backend}
}

// ownerRefusal reports whether meta, key's catalog record, is held by
// another node, and if so returns the refusal that sends its requests there:
// a local binding's (placement.NotAReplicaError.LocalBinding), whose one
// replica is the owner. Nothing is opened for such a record on this node.
func (m *Manager) ownerRefusal(key dbKey, meta DatabaseMeta) (*placement.NotAReplicaError, bool) {
	local := m.LocalNode()
	if meta.OwnerNode == "" || meta.OwnerNode == local {
		return nil, false
	}
	return &placement.NotAReplicaError{
		TenantID: key.tenant,
		Database: key.name,
		NodeID:   local,
		Replicas: []placement.Replica{{NodeID: meta.OwnerNode, RaftAddr: meta.OwnerNode}},
	}, true
}

// holdsInMemoryStore reports whether the node's binding factory materializes
// cfg in a memory store of its own: the database's contents live only in
// that open store, so it must not be closed to be reopened later.
func (m *Manager) holdsInMemoryStore(cfg DatabaseConfig) (bool, error) {
	resolver, ok := m.factory.(RecordBindingResolver)
	if !ok {
		// A factory with no bindings (EmbeddedBackendFactory) opens a
		// memory database in an independent store of its own: an embedded
		// one has no copy anywhere else either.
		return cfg.Backend == BackendMemory && (cfg.Mode == "" || cfg.Mode == ModeEmbedded) && cfg.Raft == nil, nil
	}
	b, err := resolver.RecordBinding(cfg)
	if err != nil {
		return false, fmt.Errorf("database %q: resolve its binding: %w", cfg.Name, err)
	}
	return b != nil && b.Backend == BackendMemory, nil
}

// remoteInfo describes a database another node holds, from its catalog
// record alone: a listing reports it without opening it here.
func remoteInfo(meta DatabaseMeta) DatabaseInfo {
	status := StatusRemote
	if meta.Dropping {
		status = StatusDropping
	}
	info := DatabaseInfo{
		TenantID:     meta.TenantID,
		Name:         meta.Name,
		Backend:      meta.Backend,
		Status:       status,
		Protocol:     meta.Protocol,
		DataDir:      meta.DataDir,
		Mode:         meta.Mode,
		StorageCodec: meta.StorageCodec,
		Replicas:     meta.Replicas,
		DedicatedWAL: meta.DedicatedWAL,
		Raft:         meta.Raft,
		Barrier:      meta.Barrier,
		Connection:   meta.Connection,
		SQL:          meta.SQL,
		OwnerNode:    meta.OwnerNode,
	}
	if meta.Raft != nil {
		info.ShardID = meta.Raft.ShardID
	}
	return info
}

// BindingOwnerUnavailableError reports that a request for a database held on
// one node (DatabaseMeta.OwnerNode) was forwarded to that node and it did not
// serve it: the owner is stopped, unreachable, or not a member this node
// knows. The database is unavailable until its owner is back, which is what
// a backend that is not raft means (OD-2). Err is the forwarding failure.
type BindingOwnerUnavailableError struct {
	TenantID string
	Name     string
	Owner    string
	Err      error
}

// Error returns a human-readable description naming the owner.
func (e *BindingOwnerUnavailableError) Error() string {
	msg := "database: database " + strconv.Quote(e.Name) + " is held by node " + strconv.Quote(e.Owner) + ", which did not serve the request"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the forwarding failure.
func (e *BindingOwnerUnavailableError) Unwrap() error {
	return e.Err
}
