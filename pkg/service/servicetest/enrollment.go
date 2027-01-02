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

package servicetest

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// NewTenantEnrollment builds the real enrollment-settings service for the
// tenants tenants knows, each with its own in-memory store. l receives its
// audit events; for a nil l they go to a ring buffer of its own. Every change of a tenant named in contended loses to another
// writer.
func NewTenantEnrollment(t testing.TB, tenants enrollpolicy.TenantLookup, l audit.AuditLogger, contended ...string) *enrollpolicy.Service {
	t.Helper()
	if l == nil {
		l = audit.NewRingBuffer(64)
	}
	resolver := &memoryResolver{stores: map[string]kvstore.KVStore{}}
	for _, id := range contended {
		resolver.stores[id] = losingStore{kvstore.NewMemoryKVStore()}
	}
	svc, err := enrollpolicy.NewService(resolver, tenants, nil, enrollpolicy.WithAuditLogger(l))
	if err != nil {
		t.Fatalf("NewTenantEnrollment: %v", err)
	}
	return svc
}

// losingStore is a store whose conditional writes always find another
// writer's value.
type losingStore struct{ kvstore.AtomicKVStore }

func (losingStore) PutIfAbsent(context.Context, string, []byte) (bool, error) { return false, nil }

func (losingStore) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, nil
}
