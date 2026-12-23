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

/**
 * Wire contract for WailsClient.admin.nodeCompaction / setNodeCompaction: the
 * calls reach AdminBinding.NodeCompaction() and
 * AdminBinding.SetNodeCompaction(policy) with the Go
 * *DatabaseCompactionConfig -- null for no policy, both ways.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installAdminBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { AdminBinding: binding } } });
}

describe('WailsClient admin node-keyspace compaction', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('reads the policy, and null as undefined', async () => {
        const nodeCompaction = vi.fn<BindingFn>()
            .mockResolvedValueOnce({ mode: 'revision', retainRevisions: 10 })
            .mockResolvedValueOnce(null);
        installAdminBinding({ NodeCompaction: nodeCompaction });

        const client = new WailsClient();
        expect(await client.admin.nodeCompaction()).toEqual({ mode: 'revision', retainRevisions: 10 });
        expect(await client.admin.nodeCompaction()).toBeUndefined();
        expect(nodeCompaction).toHaveBeenCalledTimes(2);
    });

    it('passes the policy to the binding, and null to turn it off', async () => {
        const setNodeCompaction = vi.fn<BindingFn>(async (policy: unknown) => policy);
        installAdminBinding({ SetNodeCompaction: setNodeCompaction });

        const client = new WailsClient();
        const set = await client.admin.setNodeCompaction({ mode: 'period', retainPeriod: '24h' });
        expect(setNodeCompaction).toHaveBeenLastCalledWith({ mode: 'period', retainPeriod: '24h' });
        expect(set).toEqual({ mode: 'period', retainPeriod: '24h' });

        const off = await client.admin.setNodeCompaction();
        expect(setNodeCompaction).toHaveBeenLastCalledWith(null);
        expect(off).toBeUndefined();
    });

    it('propagates a refusal from the binding', async () => {
        installAdminBinding({
            SetNodeCompaction: vi.fn<BindingFn>(async () => {
                throw new Error('permission denied');
            }),
        });

        await expect(new WailsClient().admin.setNodeCompaction({ mode: 'revision', retainRevisions: 1 }))
            .rejects.toThrow('permission denied');
    });
});
