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

/**
 * Wire contract for the WailsClient cluster admin operations: addObserver,
 * transferLeadership, startShard, stopShard and stateHashes. Each forwards to
 * its Go AdminBinding method on the active connection (embedded or remote),
 * as the browser client does over REST; the Go bindings speak snake_case
 * JSON (sdk/go/transport/types.go StartShardRequest, StateHashesResponse).
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installAdminBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { AdminBinding: binding } } });
}

describe('WailsClient admin cluster operations', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('addObserver forwards shard, replica, address and identity', async () => {
        const addObserver = vi.fn<BindingFn>(async () => null);
        installAdminBinding({ AddObserver: addObserver });
        await new WailsClient().admin.addObserver(1, 4, '10.0.0.4:7000', 'node-4');
        expect(addObserver).toHaveBeenCalledWith(1, 4, '10.0.0.4:7000', 'node-4');
    });

    it('addObserver sends an empty identity when none is given', async () => {
        const addObserver = vi.fn<BindingFn>(async () => null);
        installAdminBinding({ AddObserver: addObserver });
        await new WailsClient().admin.addObserver(1, 4, '10.0.0.4:7000');
        expect(addObserver).toHaveBeenCalledWith(1, 4, '10.0.0.4:7000', '');
    });

    it('transferLeadership forwards shard and target replica', async () => {
        const transfer = vi.fn<BindingFn>(async () => null);
        installAdminBinding({ TransferLeadership: transfer });
        await new WailsClient().admin.transferLeadership(1, 2);
        expect(transfer).toHaveBeenCalledWith(1, 2);
    });

    it('startShard sends the request in snake_case with member keys intact', async () => {
        const startShard = vi.fn<BindingFn>(async () => null);
        installAdminBinding({ StartShard: startShard });
        await new WailsClient().admin.startShard({
            shardId: 7,
            replicaId: 3,
            members: { 1: '10.0.0.1:7000', 3: '10.0.0.3:7000' },
            join: true,
        });
        expect(startShard).toHaveBeenCalledWith({
            shard_id: 7,
            replica_id: 3,
            members: { 1: '10.0.0.1:7000', 3: '10.0.0.3:7000' },
            join: true,
        });
    });

    it('stopShard forwards the shard id', async () => {
        const stopShard = vi.fn<BindingFn>(async () => null);
        installAdminBinding({ StopShard: stopShard });
        await new WailsClient().admin.stopShard(5);
        expect(stopShard).toHaveBeenCalledWith(5);
    });

    it('stateHashes forwards the shard ids and decodes the snake_case reply', async () => {
        const stateHashes = vi.fn<BindingFn>(async () => ({
            node_id: 'node-1',
            replicas: [
                {
                    tenant_id: '',
                    shard_id: 1,
                    replica_id: 2,
                    applied_index: 42,
                    records: 7,
                    hash: 'abcd',
                },
            ],
        }));
        installAdminBinding({ StateHashes: stateHashes });
        const resp = await new WailsClient().admin.stateHashes([1]);
        expect(stateHashes).toHaveBeenCalledWith([1]);
        expect(resp).toEqual({
            nodeId: 'node-1',
            replicas: [
                {
                    tenantId: '',
                    shardId: 1,
                    replicaId: 2,
                    appliedIndex: 42,
                    records: 7,
                    hash: 'abcd',
                },
            ],
        });
    });

    it('stateHashes sends an empty list (every shard) when no ids are given', async () => {
        const stateHashes = vi.fn<BindingFn>(async () => ({ node_id: 'n', replicas: [] }));
        installAdminBinding({ StateHashes: stateHashes });
        await new WailsClient().admin.stateHashes();
        expect(stateHashes).toHaveBeenCalledWith([]);
    });

    it('propagates a binding rejection', async () => {
        const refuse = async (): Promise<unknown> => {
            throw new Error('transport: unsupported capability');
        };
        installAdminBinding({
            AddObserver: refuse,
            TransferLeadership: refuse,
            StartShard: refuse,
            StopShard: refuse,
            StateHashes: refuse,
        });
        const admin = new WailsClient().admin;
        await expect(admin.addObserver(1, 4, 'a')).rejects.toThrow(/unsupported capability/);
        await expect(admin.transferLeadership(1, 2)).rejects.toThrow(/unsupported capability/);
        await expect(admin.startShard({ shardId: 1, replicaId: 1, members: { '1': '127.0.0.1:7001' }, join: false })).rejects.toThrow(/unsupported capability/);
        await expect(admin.stopShard(1)).rejects.toThrow(/unsupported capability/);
        await expect(admin.stateHashes()).rejects.toThrow(/unsupported capability/);
    });
});
