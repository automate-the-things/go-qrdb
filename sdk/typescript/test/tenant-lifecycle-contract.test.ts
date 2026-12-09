// Copyright 2026 Jeremy Hahn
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
 * Wire contract for the tenant lifecycle calls on both transports:
 * tenants.barrierSeal (POST /v1/tenants/{id}/barrier/seal, 204;
 * TenantBinding.BarrierSeal), tenants.listDeleted (GET
 * /v1/tenants/deleted/list?page_size&page_token; TenantBinding.ListDeleted),
 * tenants.reconcileDeleted (POST /v1/tenants/deleted/reconcile;
 * TenantBinding.ReconcileDeleted) and tenants.update with a status
 * (PUT /v1/tenants/{id} {"status"}; TenantBinding.Update).
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

interface Call {
    method: string;
    path: string;
    query: string;
    body?: unknown;
}

function stubFetch(body: unknown, status = 200): Call[] {
    const calls: Call[] = [];
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
        const url = new URL(typeof input === 'string' ? input : (input as URL).toString());
        calls.push({
            method: init?.method ?? 'GET',
            path: url.pathname,
            query: url.search,
            body: typeof init?.body === 'string' ? JSON.parse(init.body) : undefined,
        });
        if (status === 204) {
            return new Response(null, { status });
        }
        return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
    });
    return calls;
}

async function restClient(): Promise<RestClient> {
    const client = new RestClient('https://db.example.com:8443');
    stubFetch({ status: 'ok' });
    await client.connection.connect('https://db.example.com:8443');
    return client;
}

function installTenantBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { TenantBinding: binding } } });
}

const wireTenant = {
    id: 'acme',
    name: 'Acme',
    isolation_type: 'barrier',
    status: 'suspended',
    created_at: '2026-12-01T00:00:00Z',
    updated_at: '2026-12-05T00:00:00Z',
};

const wireReport = {
    inspected: 3,
    reclaimed: [{ tenant_id: 'gone-1', path: '/data/gone-1' }],
    skipped: [{ tenant_id: 'gone-2', reason: 'live tenant record' }],
    failed: [{ tenant_id: 'gone-3', op: 'remove', path: '/data/gone-3', error: 'permission denied' }],
};

const camelReport = {
    inspected: 3,
    reclaimed: [{ tenantId: 'gone-1', path: '/data/gone-1' }],
    skipped: [{ tenantId: 'gone-2', reason: 'live tenant record' }],
    failed: [{ tenantId: 'gone-3', op: 'remove', path: '/data/gone-3', error: 'permission denied' }],
};

describe('RestClient tenant lifecycle', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('barrierSeal POSTs the path-escaped seal route and accepts 204', async () => {
        const client = await restClient();
        const calls = stubFetch(null, 204);

        await expect(client.tenants.barrierSeal('a/b')).resolves.toBeUndefined();

        expect(calls).toEqual([{ method: 'POST', path: '/v1/tenants/a%2Fb/barrier/seal', query: '', body: undefined }]);
    });

    it('barrierSeal surfaces the server refusal', async () => {
        const client = await restClient();
        stubFetch({ error: 'tenant barrier not initialized', code: 'BARRIER_NOT_INITIALIZED' }, 409);

        await expect(client.tenants.barrierSeal('acme')).rejects.toThrow(/not initialized/);
    });

    it('listDeleted GETs the deleted list with page_size and page_token and camel-cases tombstones', async () => {
        const client = await restClient();
        const calls = stubFetch({
            tombstones: [{ id: 'gone-1', name: 'Gone', isolation_type: 'volume', volume_pool: 'fast', deleted_at: '2026-12-02T00:00:00Z' }],
            next_page_token: 'tok-2',
        });

        const page = await client.tenants.listDeleted({ pageSize: 25, pageToken: 'tok-1' });

        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('GET');
        expect(calls[0].path).toBe('/v1/tenants/deleted/list');
        expect(new URLSearchParams(calls[0].query).get('page_size')).toBe('25');
        expect(new URLSearchParams(calls[0].query).get('page_token')).toBe('tok-1');
        expect(page).toEqual({
            tombstones: [{ id: 'gone-1', name: 'Gone', isolationType: 'volume', volumePool: 'fast', deletedAt: '2026-12-02T00:00:00Z' }],
            nextPageToken: 'tok-2',
        });
    });

    it('listDeleted sends no query for the first page and answers an empty list for a null one', async () => {
        const client = await restClient();
        const calls = stubFetch({ tombstones: null });

        const page = await client.tenants.listDeleted();

        expect(calls[0].path).toBe('/v1/tenants/deleted/list');
        expect(calls[0].query).toBe('');
        expect(page.tombstones).toEqual([]);
    });

    it('reconcileDeleted POSTs the reconcile route and camel-cases the report', async () => {
        const client = await restClient();
        const calls = stubFetch(wireReport);

        const report = await client.tenants.reconcileDeleted();

        expect(calls).toEqual([{ method: 'POST', path: '/v1/tenants/deleted/reconcile', query: '', body: undefined }]);
        expect(report).toEqual(camelReport);
    });

    it('update with a status PUTs {"status"} to the tenant', async () => {
        const client = await restClient();
        // The REST route answers the bare tenant.
        const calls = stubFetch(wireTenant);

        const resp = await client.tenants.update('acme', { status: 'suspended' });

        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('PUT');
        expect(calls[0].path).toBe('/v1/tenants/acme');
        expect(calls[0].body).toEqual({ status: 'suspended' });
        expect(resp.tenant.status).toBe('suspended');
    });
});

describe('WailsClient tenant lifecycle', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('barrierSeal calls TenantBinding.BarrierSeal with the tenant id', async () => {
        const BarrierSeal = vi.fn<BindingFn>(async () => undefined);
        installTenantBinding({ BarrierSeal });

        await expect(new WailsClient().tenants.barrierSeal('acme')).resolves.toBeUndefined();

        expect(BarrierSeal).toHaveBeenCalledWith('acme');
    });

    it('barrierSeal surfaces the binding error', async () => {
        installTenantBinding({ BarrierSeal: vi.fn<BindingFn>(async () => { throw new Error('tenant "acme" barrier not initialized'); }) });

        await expect(new WailsClient().tenants.barrierSeal('acme')).rejects.toThrow(/not initialized/);
    });

    it('listDeleted sends snake_case paging and camel-cases tombstones', async () => {
        const ListDeleted = vi.fn<BindingFn>(async () => ({
            tombstones: [{ id: 'gone-1', name: 'Gone', deleted_at: '2026-12-02T00:00:00Z' }],
            next_page_token: 'tok-2',
        }));
        installTenantBinding({ ListDeleted });

        const page = await new WailsClient().tenants.listDeleted({ pageSize: 25, pageToken: 'tok-1' });

        expect(ListDeleted).toHaveBeenCalledWith({ page_size: 25, page_token: 'tok-1' });
        expect(page).toEqual({
            tombstones: [{ id: 'gone-1', name: 'Gone', deletedAt: '2026-12-02T00:00:00Z' }],
            nextPageToken: 'tok-2',
        });
    });

    it('listDeleted with no request sends an empty request and answers an empty list for a null one', async () => {
        const ListDeleted = vi.fn<BindingFn>(async () => ({ tombstones: null }));
        installTenantBinding({ ListDeleted });

        const page = await new WailsClient().tenants.listDeleted();

        expect(ListDeleted).toHaveBeenCalledWith({});
        expect(page.tombstones).toEqual([]);
    });

    it('reconcileDeleted calls TenantBinding.ReconcileDeleted and camel-cases the report', async () => {
        const ReconcileDeleted = vi.fn<BindingFn>(async () => wireReport);
        installTenantBinding({ ReconcileDeleted });

        const report = await new WailsClient().tenants.reconcileDeleted();

        expect(ReconcileDeleted).toHaveBeenCalledWith();
        expect(report).toEqual(camelReport);
    });

    it('update with a status sends {status} to TenantBinding.Update', async () => {
        const Update = vi.fn<BindingFn>(async () => ({ tenant: wireTenant }));
        installTenantBinding({ Update });

        const resp = await new WailsClient().tenants.update('acme', { status: 'suspended' });

        expect(Update).toHaveBeenCalledTimes(1);
        expect(Update.mock.calls[0][0]).toBe('acme');
        expect(Update.mock.calls[0][1]).toMatchObject({ status: 'suspended' });
        expect(resp.tenant.status).toBe('suspended');
    });
});
