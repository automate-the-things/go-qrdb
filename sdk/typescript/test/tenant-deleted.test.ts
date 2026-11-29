/**
 * Deleted-tenants wire contract: GET /v1/tenants/deleted/list pages the
 * retired tenant ids (tenant.DeletedTenantsPage) and POST
 * /v1/tenants/deleted/reconcile returns the node's ReconcileReport
 * (pkg/api/rest/handlers_tenants.go). Both are REST only: the desktop
 * TenantBinding has no such method.
 */
import { describe, it, expect, vi, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';
import { NotImplementedError } from '../src/index.js';

function jsonResponse(body: unknown): Response {
    return new Response(JSON.stringify(body), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
    });
}

async function connected(onFetch: (url: string, init?: RequestInit) => unknown): Promise<RestClient> {
    vi.stubGlobal('fetch', async () => jsonResponse({ status: 'ok' }));
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => jsonResponse(onFetch(String(input), init)));
    return client;
}

afterEach(() => {
    vi.unstubAllGlobals();
});

describe('tenants.listDeleted (REST)', () => {
    it('GETs /v1/tenants/deleted/list with the page options and camel-cases the page', async () => {
        const calls: { url: string; method: string }[] = [];
        const client = await connected((url, init) => {
            calls.push({ url, method: init?.method ?? 'GET' });
            return {
                tombstones: [{ id: 'acme', name: 'Acme', isolation_type: 'prefix', deleted_at: '2026-11-01T00:00:00Z' }],
                next_page_token: 'tok2',
            };
        });
        const page = await client.tenants.listDeleted({ pageSize: 2, pageToken: 'tok1' });
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('GET');
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/v1/tenants/deleted/list');
        expect(url.searchParams.get('page_size')).toBe('2');
        expect(url.searchParams.get('page_token')).toBe('tok1');
        expect(page.nextPageToken).toBe('tok2');
        expect(page.tombstones[0].id).toBe('acme');
        expect(page.tombstones[0].isolationType).toBe('prefix');
        expect(page.tombstones[0].deletedAt).toBe('2026-11-01T00:00:00Z');
    });

    it('sends no query without options and maps a null list to empty', async () => {
        let seen = '';
        const client = await connected((url) => {
            seen = url;
            return { tombstones: null };
        });
        const page = await client.tenants.listDeleted();
        expect(new URL(seen).search).toBe('');
        expect(page.tombstones).toEqual([]);
    });
});

describe('tenants.reconcileDeleted (REST)', () => {
    it('POSTs /v1/tenants/deleted/reconcile and returns the report', async () => {
        const calls: { url: string; method: string }[] = [];
        const client = await connected((url, init) => {
            calls.push({ url, method: init?.method ?? 'GET' });
            return {
                inspected: 3,
                reclaimed: [{ tenant_id: 'acme', path: '/data/acme' }],
                failed: [{ tenant_id: 'beta', op: 'remove', error: 'busy' }],
            };
        });
        const report = await client.tenants.reconcileDeleted();
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/v1/tenants/deleted/reconcile');
        expect(report.inspected).toBe(3);
        expect(report.reclaimed?.[0].tenantId).toBe('acme');
        expect(report.failed?.[0].op).toBe('remove');
    });
});

describe('tenants deleted methods (Wails)', () => {
    it('are REST only and throw NotImplementedError', async () => {
        vi.stubGlobal('window', { go: { main: { TenantBinding: {} } } });
        const client = new WailsClient();
        await expect(client.tenants.listDeleted()).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.tenants.reconcileDeleted()).rejects.toBeInstanceOf(NotImplementedError);
    });
});
