/**
 * REST contract of the built-in role reconcile calls (row #1893):
 * `RestClient.roles.reconcileBuiltIn` and `reconcileBuiltInAllTenants`
 * against `POST /roles/reconcile` and `POST /roles/reconcile/all-tenants`
 * (pkg/api/rest/handlers_roles.go), over a fake fetch.
 */

import { describe, it, expect, vi, beforeEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { TransportError } from '../src/errors.js';

interface CapturedRequest {
    url: string;
    path: string;
    method: string;
    body: unknown;
}

interface RouteResponse {
    status?: number;
    body?: unknown;
}

function installRouter(routes: Record<string, RouteResponse>): { calls: CapturedRequest[] } {
    const calls: CapturedRequest[] = [];
    vi.stubGlobal(
        'fetch',
        async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
            const url = typeof input === 'string' ? input : (input as URL).toString();
            const method = init?.method ?? 'GET';
            const path = new URL(url).pathname;
            let body: unknown;
            if (init?.body && typeof init.body === 'string') {
                try { body = JSON.parse(init.body); } catch { body = init.body; }
            }
            calls.push({ url, path, method, body });
            const route = routes[`${method} ${path}`];
            const status = route?.status ?? 200;
            return new Response(JSON.stringify(route?.body ?? {}), {
                status,
                headers: { 'Content-Type': 'application/json' },
            });
        },
    );
    return { calls };
}

async function connectedClient(): Promise<RestClient> {
    installRouter({ 'GET /health': { body: { status: 'ok' } } });
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    return client;
}

describe('roles reconcile REST contract', () => {
    beforeEach(() => vi.unstubAllGlobals());

    it('reconcileBuiltIn(tenant) posts tenant_id and maps the changed roles', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({
            'POST /roles/reconcile': {
                body: {
                    tenant_id: 'acme',
                    roles: [
                        { role_id: 'r-admin', name: 'admin', created: false, added: ['certs:issue'], removed: ['certs:generate'] },
                        { role_id: 'r-auditor', name: 'auditor', created: true, added: ['audit:read'] },
                    ],
                },
            },
        });
        const got = await client.roles.reconcileBuiltIn('acme');
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('POST');
        expect(calls[0].path).toBe('/roles/reconcile');
        expect(calls[0].body).toEqual({ tenant_id: 'acme' });
        expect(got).toEqual({
            tenantId: 'acme',
            roles: [
                { roleId: 'r-admin', name: 'admin', created: false, added: ['certs:issue'], removed: ['certs:generate'] },
                { roleId: 'r-auditor', name: 'auditor', created: true, added: ['audit:read'], removed: [] },
            ],
        });
    });

    it('reconcileBuiltIn() sends no tenant_id; an absent roles list is []', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({ 'POST /roles/reconcile': { body: { tenant_id: 'system' } } });
        const got = await client.roles.reconcileBuiltIn();
        expect(calls[0].body).toEqual({});
        expect(got).toEqual({ tenantId: 'system', roles: [] });
    });

    it('reconcileBuiltInAllTenants posts the pass and maps tenants, skipped and failed', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({
            'POST /roles/reconcile/all-tenants': {
                body: {
                    tenants: [
                        { tenant_id: 'system' },
                        { tenant_id: 'acme', roles: [{ role_id: 'r-admin', name: 'admin', created: false, removed: ['certs:generate'] }] },
                    ],
                    skipped: [{ tenant_id: 'vault', reason: 'sealed', detail: 'barrier sealed' }],
                    failed: [{ tenant_id: 'broken', error: 'storage unavailable' }],
                },
            },
        });
        const got = await client.roles.reconcileBuiltInAllTenants();
        expect(calls[0].method).toBe('POST');
        expect(calls[0].path).toBe('/roles/reconcile/all-tenants');
        expect(calls[0].body).toEqual({});
        expect(got).toEqual({
            tenants: [
                { tenantId: 'system', roles: [] },
                { tenantId: 'acme', roles: [{ roleId: 'r-admin', name: 'admin', created: false, added: [], removed: ['certs:generate'] }] },
            ],
            skipped: [{ tenantId: 'vault', reason: 'sealed', detail: 'barrier sealed' }],
            failed: [{ tenantId: 'broken', error: 'storage unavailable' }],
        });
    });

    it('reconcileBuiltInAllTenants turns each absent list into []', async () => {
        const client = await connectedClient();
        installRouter({ 'POST /roles/reconcile/all-tenants': { body: {} } });
        const got = await client.roles.reconcileBuiltInAllTenants();
        expect(got).toEqual({ tenants: [], skipped: [], failed: [] });
    });

    it('surfaces the server refusal with its message', async () => {
        const client = await connectedClient();
        installRouter({
            'POST /roles/reconcile/all-tenants': {
                status: 403,
                body: { error: 'permission denied: roles:reconcile_all' },
            },
        });
        const p = client.roles.reconcileBuiltInAllTenants();
        await expect(p).rejects.toBeInstanceOf(TransportError);
        await expect(p).rejects.toThrow('roles:reconcile_all');
    });
});
