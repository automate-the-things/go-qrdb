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

package tenant

import "context"

// RecordedTenantIDs returns the ID of every tenant the catalog holds a record
// for, in the store's order. ListTenants leaves out a record it cannot decode;
// this does not, so a caller that must not miss a tenant (a backup) sees it.
// It checks no permission: the caller must be authorised for the whole node.
func (s *TenantService) RecordedTenantIDs(ctx context.Context) ([]string, error) {
	return recordedTenantIDs(ctx, s.store.List)
}

// RecordedTenantIDs is TenantService.RecordedTenantIDs on a node without the
// seal subsystem.
func (s *kvTenantService) RecordedTenantIDs(ctx context.Context) ([]string, error) {
	return recordedTenantIDs(ctx, s.store.List)
}

// recordedTenantIDs reads the IDs from the record keys and opens no record.
func recordedTenantIDs(ctx context.Context, list func(context.Context, string) ([]string, error)) ([]string, error) {
	keys, err := list(ctx, metadataPrefix)
	if err != nil {
		return nil, &StoreError{Op: "list", Err: err}
	}
	ids := make([]string, 0, len(keys))
	for _, key := range keys {
		ids = append(ids, TenantIDFromKey(key))
	}
	return ids, nil
}
