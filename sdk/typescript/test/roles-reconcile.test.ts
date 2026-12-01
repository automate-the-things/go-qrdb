/**
 * Built-in role reconcile wire contract: POST /roles/reconcile takes an
 * optional tenant_id (empty = the caller's tenant) and returns the
 * reconcileRolesResponse (pkg/api/rest/handlers_roles.go). REST only: the
 * desktop RoleBinding has no such method.
 */
import { describe, it, expect, vi, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';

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

describe('roles.reconcile (REST)', () => {
    it('POSTs /roles/reconcile with the tenant and camel-cases the report', async () => {
        const calls: { url: string; method: string; body: string }[] = [];
        const client = await connected((url, init) => {
            calls.push({ url, method: init?.method ?? 'GET', body: String(init?.body ?? '') });
            return {
                tenant_id: 'acme',
                roles: [
                    { role_id: 'r1', name: 'admin', created: false, added: ['kv:read'], removed: ['kv:old'] },
                    { role_id: 'r2', name: 'reader', created: true },
                ],
            };
        });
        const report = await client.roles.reconcile('acme');
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/roles/reconcile');
        expect(JSON.parse(calls[0].body)).toEqual({ tenant_id: 'acme' });
        expect(report.tenantId).toBe('acme');
        expect(report.roles[0]).toEqual({ roleId: 'r1', name: 'admin', created: false, added: ['kv:read'], removed: ['kv:old'] });
        expect(report.roles[1]).toEqual({ roleId: 'r2', name: 'reader', created: true, added: [], removed: [] });
    });

    it('sends an empty body without a tenant and maps no roles to empty', async () => {
        let body = '';
        const client = await connected((_url, init) => {
            body = String(init?.body ?? '');
            return { tenant_id: 'default' };
        });
        const report = await client.roles.reconcile();
        expect(JSON.parse(body)).toEqual({});
        expect(report.roles).toEqual([]);
    });
});

describe('roles.reconcile (Wails)', () => {
    it('calls RoleBinding.Reconcile and maps the report as REST does', async () => {
        const Reconcile = vi.fn(async () => ({
            tenant_id: 'acme',
            roles: [
                { role_id: 'r1', name: 'admin', created: false, added: ['kv:read'], removed: ['kv:old'] },
                { role_id: 'r2', name: 'reader', created: true },
            ],
        }));
        vi.stubGlobal('window', { go: { main: { RoleBinding: { Reconcile } } } });
        const client = new WailsClient();
        const report = await client.roles.reconcile('acme');
        expect(Reconcile).toHaveBeenCalledWith('acme');
        expect(report.tenantId).toBe('acme');
        expect(report.roles[0]).toEqual({ roleId: 'r1', name: 'admin', created: false, added: ['kv:read'], removed: ['kv:old'] });
        expect(report.roles[1]).toEqual({ roleId: 'r2', name: 'reader', created: true, added: [], removed: [] });
    });

    it('sends an empty tenant for the caller and maps no roles to empty', async () => {
        const Reconcile = vi.fn(async () => ({ tenant_id: 'default' }));
        vi.stubGlobal('window', { go: { main: { RoleBinding: { Reconcile } } } });
        const report = await new WailsClient().roles.reconcile();
        expect(Reconcile).toHaveBeenCalledWith('');
        expect(report).toEqual({ tenantId: 'default', roles: [] });
    });
});
