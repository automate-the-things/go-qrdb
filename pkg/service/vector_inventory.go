// Copyright (c) 2025 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// vectorInventoryPrefix is the system-KV prefix of the replicated vector
// namespace inventory: one marker key per node and namespace,
// vectorInventoryPrefix + <node> + "/" + <namespace>. Vector stores are
// node-local, so a node's own store cannot tell whether a peer holds a
// tenant's vectors under the node key; the inventory, replicated through
// the system shard, can.
const vectorInventoryPrefix = InternalKeyPrefixSystem + "vector/namespaces/"

// vectorInventoryMarker is the value of an inventory marker: only the key
// carries information.
var vectorInventoryMarker = []byte{1}

// VectorInventoryKV is the part of the system shard's KV store the vector
// namespace inventory writes and reads.
type VectorInventoryKV interface {
	Put(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
	ListAll(ctx context.Context, prefix string) ([]string, error)
}

// VectorInventoryError reports that the replicated vector namespace
// inventory could not be written or read. A create the inventory cannot
// record is refused, so no vectors exist without a marker.
type VectorInventoryError struct {
	Op        string
	Namespace string
	Err       error
}

func (e *VectorInventoryError) Error() string {
	if e.Namespace == "" {
		return "vector namespace inventory " + e.Op + ": " + e.Err.Error()
	}
	return "vector namespace inventory " + e.Op + " " + e.Namespace + ": " + e.Err.Error()
}

func (e *VectorInventoryError) Unwrap() error { return e.Err }

// inventoriedVectorStorage is a node-local vector.Storage that records each
// namespace it holds in the replicated inventory: the marker is written
// before the namespace is created (a marker that cannot be written refuses
// the create) and removed after the namespace is deleted, also when the
// store no longer holds it (the recovery path for a marker a failed create
// left behind). A stale marker only over-refuses a strict tightening; a
// namespace without a marker never exists.
type inventoriedVectorStorage struct {
	vector.Storage
	kv   VectorInventoryKV
	node string
	// mu orders a create and a delete of the same store, so a delete's
	// marker removal never lands after a concurrent create's marker write
	// while that create's namespace survives.
	mu sync.Mutex
}

// NewInventoriedVectorStorage wraps the node-local store inner so every
// namespace it creates is recorded under nodeID in the inventory kv (the
// system shard's KV service). NewVectorInventory reads the inventory back.
func NewInventoriedVectorStorage(inner vector.Storage, kv VectorInventoryKV, nodeID uint64) vector.Storage {
	return &inventoriedVectorStorage{Storage: inner, kv: kv, node: strconv.FormatUint(nodeID, 10)}
}

func (s *inventoriedVectorStorage) key(namespace string) string {
	return vectorInventoryPrefix + s.node + "/" + namespace
}

// CreateNamespace implements vector.Storage.
func (s *inventoriedVectorStorage) CreateNamespace(ctx context.Context, info *vector.NamespaceInfo) error {
	if info == nil || info.Name == "" {
		// The store refuses an unnamed namespace; there is nothing to record.
		return s.Storage.CreateNamespace(ctx, info)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.kv.Put(ctx, s.key(info.Name), vectorInventoryMarker); err != nil {
		return &VectorInventoryError{Op: "record", Namespace: info.Name, Err: err}
	}
	return s.Storage.CreateNamespace(ctx, info)
}

// DeleteNamespace implements vector.Storage.
func (s *inventoriedVectorStorage) DeleteNamespace(ctx context.Context, namespace string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.Storage.DeleteNamespace(ctx, namespace)
	if err != nil && !errors.Is(err, vector.ErrNamespaceNotFound) {
		return err
	}
	if derr := s.kv.Delete(ctx, s.key(namespace)); derr != nil {
		return &VectorInventoryError{Op: "remove", Namespace: namespace, Err: derr}
	}
	return err
}

// VectorInventory is the cluster-authoritative SharedVectorNamespaces: the
// namespaces every node's node-local store holds, read from the replicated
// inventory, together with the namespaces of this node's own store. A
// strict tightening probed through it refuses while any member holds the
// tenant's vectors under the node key, and an inventory read error fails
// the probe closed.
type VectorInventory struct {
	kv    SharedNamespaceKV
	local SharedVectorNamespaces
}

var _ SharedVectorNamespaces = (*VectorInventory)(nil)

// NewVectorInventory returns the inventory read through kv (the system
// shard's KV service). local, when not nil, is this node's own node-local
// store, listed as well.
func NewVectorInventory(kv SharedNamespaceKV, local SharedVectorNamespaces) *VectorInventory {
	return &VectorInventory{kv: kv, local: local}
}

// ListNamespaces implements SharedVectorNamespaces. The returned infos carry
// only the namespace name.
func (v *VectorInventory) ListNamespaces(ctx context.Context) ([]vector.NamespaceInfo, error) {
	keys, err := v.kv.ListAll(ctx, vectorInventoryPrefix)
	if err != nil {
		return nil, &VectorInventoryError{Op: "read", Err: err}
	}
	out := make([]vector.NamespaceInfo, 0, len(keys))
	for _, k := range keys {
		_, ns, ok := strings.Cut(strings.TrimPrefix(k, vectorInventoryPrefix), "/")
		if !ok || ns == "" {
			continue
		}
		out = append(out, vector.NamespaceInfo{Name: ns})
	}
	if v.local != nil {
		infos, err := v.local.ListNamespaces(ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, infos...)
	}
	return out, nil
}
