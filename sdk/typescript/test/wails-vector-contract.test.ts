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
 * The Wails vector adapter speaks the Go wire shapes of VectorBinding:
 * transport.HybridSearchRequest reads query_vector and metadata_filter, and
 * the batch calls answer the Go BatchUpsertResponse (inserted_count) and
 * BatchDeleteVectorsResponse (deleted_count, failed_ids). The adapter maps
 * both to the shared UI shapes exactly as the REST adapter does.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';
import type { Client } from '../src/interfaces.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installVectorBinding(fns: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { VectorBinding: fns } } });
}

describe('WailsClient vector wire shapes', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('hybridSearch sends query_vector and metadata_filter', async () => {
        const spy = vi.fn<BindingFn>(async () => ({ results: [{ id: 7, score: 0.9 }], took: 1 }));
        installVectorBinding({ HybridSearch: spy });

        const resp = await new WailsClient().vector!.hybridSearch({
            namespace: 'ns',
            vector: [0.1, 0.2],
            metadataFilters: { color: 'blue' },
            k: 3,
        });

        expect(spy).toHaveBeenCalledTimes(1);
        const sent = spy.mock.calls[0]![1] as Record<string, unknown>;
        expect(spy.mock.calls[0]![0]).toBe('');
        expect(sent).toMatchObject({
            namespace: 'ns',
            query_vector: [0.1, 0.2],
            metadata_filter: { color: 'blue' },
            k: 3,
        });
        expect(sent).not.toHaveProperty('vector');
        expect(sent).not.toHaveProperty('metadata_filters');
        expect(resp.results).toHaveLength(1);
    });

    it('getVector asks the binding for the vector values and the metadata', async () => {
        // The Go GetVectorRequest defaults include_vector and
        // include_metadata to false, which omits both from the answer; the
        // detail editor would then show no values and save {} over the
        // stored metadata.
        const spy = vi.fn<BindingFn>(async () => ({ id: 12, vector: [0.5], metadata: { k: 'v' } }));
        installVectorBinding({ GetVector: spy });

        const vec = await new WailsClient().vector!.getVector({ namespace: 'ns', id: '12' });

        expect(spy).toHaveBeenCalledTimes(1);
        const sent = spy.mock.calls[0]![1] as Record<string, unknown>;
        expect(spy.mock.calls[0]![0]).toBe('');
        expect(sent).toMatchObject({ namespace: 'ns', include_vector: true, include_metadata: true });
        expect(vec.vector).toEqual([0.5]);
        expect(vec.metadata).toEqual({ k: 'v' });
    });

    it('batchUpsert maps inserted_count to succeeded and failed', async () => {
        installVectorBinding({
            BatchUpsert: vi.fn<BindingFn>(async () => ({
                ids: [1, 2], versions: [1, 1], timestamp: 5, success: true, inserted_count: 2,
            })),
        });

        const resp = await new WailsClient().vector!.batchUpsert({
            namespace: 'ns',
            vectors: [
                { id: '1', vector: [0.1], version: 0, createdAt: 0, updatedAt: 0 },
                { id: '2', vector: [0.2], version: 0, createdAt: 0, updatedAt: 0 },
                { id: '3', vector: [0.3], version: 0, createdAt: 0, updatedAt: 0 },
            ],
        });

        expect(resp).toEqual({ succeeded: 2, failed: 1 });
    });

    it('batchDeleteVectors maps deleted_count and failed_ids', async () => {
        installVectorBinding({
            BatchDeleteVectors: vi.fn<BindingFn>(async () => ({
                deleted_count: 1, failed_ids: [9], timestamp: 5, success: false,
            })),
        });

        const resp = await new WailsClient().vector!.batchDeleteVectors({ namespace: 'ns', ids: ['8', '9'] });

        expect(resp.deleted).toBe(1);
        expect(resp.failed).toBe(1);
        expect(resp.errors).toEqual([{ id: '9', error: 'not deleted' }]);
    });

    it('batchDeleteVectors reports every ID deleted when failed_ids is empty', async () => {
        installVectorBinding({
            BatchDeleteVectors: vi.fn<BindingFn>(async () => ({ deleted_count: 2, success: true })),
        });

        const resp = await new WailsClient().vector!.batchDeleteVectors({ namespace: 'ns', ids: ['a', 'b'] });

        expect(resp).toEqual({ deleted: 2, failed: 0, errors: [] });
    });

    it('rebuildIndex passes the index params as index_config', async () => {
        const seen: unknown[][] = [];
        installVectorBinding({
            RebuildIndex: async (...args: unknown[]) => {
                seen.push(args);
                return { job_id: 'r1', timestamp: 5, success: true };
            },
        });
        const client = new WailsClient();
        await client.vector!.rebuildIndex({ namespace: 'ns', indexParams: { num_bits: 6 }, shardId: 2 });
        expect(seen[0]!.at(-1)).toEqual({ namespace: 'ns', index_config: { num_bits: '6' }, shard_id: 2 });
    });

    it('round-trips a Manhattan namespace from create to inspect', async () => {
        let sent: Record<string, unknown> = {};
        installVectorBinding({
            CreateNamespace: async (...args: unknown[]) => {
                sent = args.at(-1) as Record<string, unknown>;
                return { success: true, timestamp: 1 };
            },
            GetNamespaceInfo: async () => sent,
        });
        const vector = new WailsClient().vector!;
        await vector.createNamespace({ namespace: 'ns', dimension: 8, distanceMetric: 3, indexType: 3 });
        expect(sent.distance_metric).toBe('manhattan');
        const info = await vector.getNamespaceInfo({ namespace: 'ns' });
        expect(info.distanceMetric).toBe(3);
    });

    it('reports index_type of create, search and rebuild answers', async () => {
        const answer = async () => ({ success: true, timestamp: 1, results: [], index_type: 'ivf_pq' });
        installVectorBinding({
            CreateNamespace: answer,
            SearchSimilar: answer,
            HybridSearch: answer,
            SearchByID: answer,
            RebuildIndex: answer,
        });
        const vector = new WailsClient().vector!;
        const reports = [
            await vector.createNamespace({ namespace: 'ns', dimension: 8, distanceMetric: 1, indexType: 3 }),
            await vector.searchSimilar({ namespace: 'ns', vector: [1], k: 1 }),
            await vector.hybridSearch({ namespace: 'ns', vector: [1], k: 1, metadataFilters: {} }),
            await vector.searchByID({ namespace: 'ns', id: '1', k: 1 }),
            await vector.rebuildIndex({ namespace: 'ns' }),
        ];
        expect(reports.map((r) => r.indexType)).toEqual([3, 3, 3, 3, 3]);
    });

    it("databaseScoped('x') passes 'x' first to every VectorBinding call", async () => {
        const calls: Array<{ method: string; args: unknown[] }> = [];
        const record = (method: string, answer: unknown): BindingFn =>
            async (...args: unknown[]) => {
                calls.push({ method, args });
                return answer;
            };
        installVectorBinding({
            HybridSearch: record('HybridSearch', { results: [], took: 0 }),
            GetVector: record('GetVector', { id: 1, vector: [0.1], metadata: {} }),
            BatchUpsert: record('BatchUpsert', { ids: [1], inserted_count: 1, success: true }),
            BatchDeleteVectors: record('BatchDeleteVectors', { deleted_count: 1, success: true }),
        });

        const vector = new WailsClient().databaseScoped('x').vector!;
        await vector.hybridSearch({ namespace: 'ns', vector: [0.1], metadataFilters: {}, k: 1 });
        await vector.getVector({ namespace: 'ns', id: '1' });
        await vector.batchUpsert({
            namespace: 'ns',
            vectors: [{ id: '1', vector: [0.1], version: 0, createdAt: 0, updatedAt: 0 }],
        });
        await vector.batchDeleteVectors({ namespace: 'ns', ids: ['1'] });

        expect(calls.map((c) => c.method)).toEqual([
            'HybridSearch', 'GetVector', 'BatchUpsert', 'BatchDeleteVectors',
        ]);
        for (const c of calls) {
            expect(c.args[0]).toBe('x');
            expect(c.args[1]).toMatchObject({ namespace: 'ns' });
        }
    });

    it("databaseScoped('system') targets the default database", async () => {
        const spy = vi.fn<BindingFn>(async () => ({ id: 1, vector: [0.1], metadata: {} }));
        installVectorBinding({ GetVector: spy });

        await new WailsClient('x').databaseScoped('system').vector!.getVector({ namespace: 'ns', id: '1' });

        expect(spy.mock.calls[0]![0]).toBe('');
    });

    it('a scoped client still exposes database as the DatabaseClient', () => {
        // The scope name lives in a private field; it must not shadow the
        // `database` getter that implements Client.database. The getter
        // reads window.go, so the binding is stubbed first.
        vi.stubGlobal('window', { go: { main: { DatabaseBinding: { List: vi.fn() } } } });
        const scoped: Client = new WailsClient('x');
        const rescoped: Client = new WailsClient().databaseScoped('x');
        for (const c of [scoped, rescoped]) {
            expect(typeof c.database).toBe('object');
            expect(c.database).not.toBe('x');
            expect(typeof c.database.list).toBe('function');
        }
    });
});
