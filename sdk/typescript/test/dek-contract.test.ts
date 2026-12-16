/**
 * Tenant DEK keyring contract (docs/tenant-dek/api.md): status, rotate,
 * retire and rewrap on both clients. REST sends the Go handler's snake_case
 * bodies to /v1/dek/*; Wails calls TenantBinding.DEK* with positional
 * arguments. Both surface the status and rewrap shapes camelCased.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { RestClient } from '../src/index.js';
import { WailsClient } from '../src/wails.js';

const STATUS_WIRE = {
    tenant_id: 'acme',
    algorithm: 'AES-256-GCM',
    current_version: 2,
    versions: [
        { version: 1, created_at: '2026-10-01T12:00:00Z', retired_at: '2026-10-01T13:00:00Z' },
        { version: 2, created_at: '2026-10-01T12:30:00Z', provider_id: 'software', key_ref: 'acme' },
    ],
};

const REWRAP_WIRE = { ciphertext: 'TkVX', from_version: 1, to_version: 2 };

interface Seen {
    method: string;
    path: string;
    search: string;
    body: unknown;
}

async function restClient(seen: Seen[]): Promise<RestClient> {
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(String(input));
        if (!url.pathname.startsWith('/v1/dek/')) {
            return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
        }
        seen.push({
            method: init?.method ?? 'GET',
            path: url.pathname,
            search: url.search,
            body: init?.body ? JSON.parse(String(init.body)) : undefined,
        });
        const body = url.pathname === '/v1/dek/rewrap' ? REWRAP_WIRE : STATUS_WIRE;
        return new Response(JSON.stringify(body), { status: 200 });
    }));
    const c = new RestClient('http://qrdb.test');
    await c.connection.connect('http://qrdb.test');
    return c;
}

function expectStatus(st: Awaited<ReturnType<RestClient['dek']['status']>>): void {
    expect(st.tenantId).toBe('acme');
    expect(st.algorithm).toBe('AES-256-GCM');
    expect(st.currentVersion).toBe(2);
    expect(st.versions).toHaveLength(2);
    expect(st.versions[0].retiredAt).toBe('2026-10-01T13:00:00Z');
    expect(st.versions[1].createdAt).toBe('2026-10-01T12:30:00Z');
    expect(st.versions[1].providerId).toBe('software');
    expect(st.versions[1].keyRef).toBe('acme');
}

describe('RestClient dek', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('status GETs /v1/dek/status, with tenant_id only when given', async () => {
        const seen: Seen[] = [];
        const c = await restClient(seen);
        expectStatus(await c.dek.status());
        await c.dek.status('acme');
        expect(seen[0]).toMatchObject({ method: 'GET', path: '/v1/dek/status', search: '' });
        expect(seen[1]).toMatchObject({ method: 'GET', path: '/v1/dek/status', search: '?tenant_id=acme' });
    });

    it('rotate POSTs /v1/dek/rotate with the tenant body', async () => {
        const seen: Seen[] = [];
        const c = await restClient(seen);
        expectStatus(await c.dek.rotate());
        await c.dek.rotate('acme');
        expect(seen[0]).toMatchObject({ method: 'POST', path: '/v1/dek/rotate', body: {} });
        expect(seen[1]).toMatchObject({ method: 'POST', path: '/v1/dek/rotate', body: { tenant_id: 'acme' } });
    });

    it('retire POSTs /v1/dek/retire with the version', async () => {
        const seen: Seen[] = [];
        const c = await restClient(seen);
        expectStatus(await c.dek.retire(1));
        await c.dek.retire(3, 'acme');
        expect(seen[0]).toMatchObject({ method: 'POST', path: '/v1/dek/retire', body: { version: 1 } });
        expect(seen[1]).toMatchObject({ method: 'POST', path: '/v1/dek/retire', body: { tenant_id: 'acme', version: 3 } });
    });

    it('rewrap POSTs /v1/dek/rewrap and camelCases the versions', async () => {
        const seen: Seen[] = [];
        const c = await restClient(seen);
        const rw = await c.dek.rewrap({ ciphertext: 'T0xE', aad: 'QUFE' });
        expect(rw).toEqual({ ciphertext: 'TkVX', fromVersion: 1, toVersion: 2 });
        await c.dek.rewrap({ ciphertext: 'T0xE', tenantId: 'acme' });
        expect(seen[0]).toMatchObject({ method: 'POST', path: '/v1/dek/rewrap', body: { ciphertext: 'T0xE', aad: 'QUFE' } });
        expect(seen[1].body).toEqual({ tenant_id: 'acme', ciphertext: 'T0xE' });
    });

    it('surfaces the server refusal', async () => {
        vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
            if (!new URL(String(input)).pathname.startsWith('/v1/dek/')) {
                return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
            }
            return new Response(JSON.stringify({ error: 'cannot retire the current version' }), { status: 409 });
        }));
        const c = new RestClient('http://qrdb.test');
        await c.connection.connect('http://qrdb.test');
        await expect(c.dek.retire(2)).rejects.toThrow(/current version/);
    });
});

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installTenantBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { TenantBinding: binding } } });
}

describe('WailsClient dek', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('status calls TenantBinding.DEKStatus', async () => {
        const DEKStatus = vi.fn(async (..._a: unknown[]): Promise<unknown> => STATUS_WIRE);
        installTenantBinding({ DEKStatus });
        const c = new WailsClient();
        expectStatus(await c.dek.status());
        await c.dek.status('acme');
        expect(DEKStatus.mock.calls).toEqual([[''], ['acme']]);
    });

    it('rotate calls TenantBinding.DEKRotate', async () => {
        const DEKRotate = vi.fn(async (..._a: unknown[]): Promise<unknown> => STATUS_WIRE);
        installTenantBinding({ DEKRotate });
        const c = new WailsClient();
        expectStatus(await c.dek.rotate());
        await c.dek.rotate('acme');
        expect(DEKRotate.mock.calls).toEqual([[''], ['acme']]);
    });

    it('retire calls TenantBinding.DEKRetire with the version', async () => {
        const DEKRetire = vi.fn(async (..._a: unknown[]): Promise<unknown> => STATUS_WIRE);
        installTenantBinding({ DEKRetire });
        const c = new WailsClient();
        expectStatus(await c.dek.retire(1));
        await c.dek.retire(3, 'acme');
        expect(DEKRetire.mock.calls).toEqual([['', 1], ['acme', 3]]);
    });

    it('rewrap calls TenantBinding.DEKRewrap and camelCases the versions', async () => {
        const DEKRewrap = vi.fn(async (..._a: unknown[]): Promise<unknown> => REWRAP_WIRE);
        installTenantBinding({ DEKRewrap });
        const c = new WailsClient();
        expect(await c.dek.rewrap({ ciphertext: 'T0xE', aad: 'QUFE' }))
            .toEqual({ ciphertext: 'TkVX', fromVersion: 1, toVersion: 2 });
        await c.dek.rewrap({ ciphertext: 'T0xE', tenantId: 'acme' });
        expect(DEKRewrap.mock.calls).toEqual([['', 'T0xE', 'QUFE'], ['acme', 'T0xE', '']]);
    });

    it('surfaces the binding error', async () => {
        installTenantBinding({ DEKRetire: async () => { throw new Error('cannot retire the current version'); } });
        await expect(new WailsClient().dek.retire(2)).rejects.toThrow(/current version/);
    });
});
