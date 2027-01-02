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

package bootstrap

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

var errProposalTimeout = errors.New("raft: proposal timed out (the write may still commit)")

// ambiguousPutStore is a memory store whose first PutIfAbsent of a role primary
// record APPLIES and then reports a timeout, as a raft proposal that timed
// out at the caller but committed does. failRollback also refuses the
// rollback's delete of that record, so the primary is left behind without
// its name index: the state #1911's retries ran into.
type ambiguousPutStore struct {
	*kvstore.MemoryKVStore
	fired        bool
	failRollback bool
	primaryKey   string
}

func (s *ambiguousPutStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if !s.fired && strings.HasPrefix(key, "__sys:roles/id/") {
		s.fired = true
		s.primaryKey = key
		if _, err := s.MemoryKVStore.PutIfAbsent(ctx, key, value); err != nil {
			return false, err
		}
		return false, errProposalTimeout
	}
	return s.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

func (s *ambiguousPutStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if s.failRollback && key == s.primaryKey {
		return false, errProposalTimeout
	}
	return s.MemoryKVStore.CompareAndDelete(ctx, key, expected)
}

// shrinkSeedRetry bounds the already-seeded lookup's wait, so a regression
// fails fast instead of waiting out the production window.
func shrinkSeedRetry(t *testing.T) {
	t.Helper()
	window, interval := firstboot.BuiltInRoleSeedRetryWindow, firstboot.BuiltInRoleSeedRetryInterval
	firstboot.BuiltInRoleSeedRetryWindow = 50 * time.Millisecond
	firstboot.BuiltInRoleSeedRetryInterval = 5 * time.Millisecond
	t.Cleanup(func() {
		firstboot.BuiltInRoleSeedRetryWindow, firstboot.BuiltInRoleSeedRetryInterval = window, interval
	})
}

// TestSeedTenantRoles_RetryAfterAmbiguousPrimaryPutConverges is #1911: the
// first seeding attempt fails with a primary put that timed out but
// committed; the retry must complete rather than be refused "id already
// exists" until the caller's budget runs out.
func TestSeedTenantRoles_RetryAfterAmbiguousPrimaryPutConverges(t *testing.T) {
	const tenantID = "vs-mcp-tenant"
	shrinkSeedRetry(t)

	for _, tc := range []struct {
		name         string
		failRollback bool
	}{
		{"rollback removes the committed primary", false},
		{"rollback cannot remove it, retry recognises it by id", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := &ambiguousPutStore{MemoryKVStore: kvstore.NewMemoryKVStore(), failRollback: tc.failRollback}
			roles, err := role.NewStore(kv)
			if err != nil {
				t.Fatalf("role.NewStore: %v", err)
			}
			deps := Dependencies{Roles: roles}
			ctx := context.Background()

			if _, err := seedTenantRoles(ctx, deps, tenantID); !errors.Is(err, errProposalTimeout) {
				t.Fatalf("first seed = %v, want the ambiguous timeout", err)
			}

			if _, err := seedTenantRoles(ctx, deps, tenantID); err != nil {
				t.Fatalf("retry after an ambiguous primary put: %v", err)
			}

			for _, want := range role.BuiltInRoles(tenantID) {
				got, gerr := roles.GetRole(ctx, want.ID)
				if gerr != nil {
					t.Fatalf("GetRole(%s): %v", want.Name, gerr)
				}
				if got.Name != want.Name || got.TenantID != tenantID {
					t.Fatalf("role %s = %+v, want %+v", want.Name, got, want)
				}
			}
		})
	}
}
