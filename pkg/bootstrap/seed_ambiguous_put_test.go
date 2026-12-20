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

// ambiguousPutStore is a memory store whose first Put of a role primary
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

func (s *ambiguousPutStore) Put(ctx context.Context, key string, value []byte) error {
	if !s.fired && strings.HasPrefix(key, "__sys:roles/id/") {
		s.fired = true
		s.primaryKey = key
		if err := s.MemoryKVStore.Put(ctx, key, value); err != nil {
			return err
		}
		return errProposalTimeout
	}
	return s.MemoryKVStore.Put(ctx, key, value)
}

func (s *ambiguousPutStore) Delete(ctx context.Context, key string) error {
	if s.failRollback && key == s.primaryKey {
		return errProposalTimeout
	}
	return s.MemoryKVStore.Delete(ctx, key)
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
