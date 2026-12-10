// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

/**
 * Tenant isolation types (row 1729, tenant-isolated-by-default).
 *
 * Every tenant has its own isolated store: the SDK offers barrier, volume
 * and raft, barrier by default, and no shared-store "prefix" type.
 */

import { describe, it, expect } from 'vitest';
import * as sdk from '../src/index.js';
import type { TenantIsolationType } from '../src/index.js';

describe('tenant isolation types', () => {
    it('offers exactly barrier, volume and raft, in that order', () => {
        expect([...sdk.TENANT_ISOLATION_TYPES]).toEqual(['barrier', 'volume', 'raft']);
    });

    it('defaults to barrier', () => {
        expect(sdk.DEFAULT_TENANT_ISOLATION_TYPE).toBe('barrier');
        expect(sdk.TENANT_ISOLATION_TYPES[0]).toBe(sdk.DEFAULT_TENANT_ISOLATION_TYPE);
    });

    it('has no prefix type', () => {
        const offered: readonly string[] = sdk.TENANT_ISOLATION_TYPES;
        expect(offered).not.toContain('prefix');
    });

    it('every offered type is a TenantIsolationType', () => {
        const byType: Record<TenantIsolationType, true> = { barrier: true, volume: true, raft: true };
        expect(Object.keys(byType).sort()).toEqual([...sdk.TENANT_ISOLATION_TYPES].sort());
    });
});
