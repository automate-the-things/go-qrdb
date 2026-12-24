/**
 * Contract of roles.listOwnPermissions (#1894) on both clients: the REST
 * client reads GET /permissions/own and unwraps its `permissions` array;
 * the Wails client calls RoleBinding.ListOwnPermissions. Both return an
 * empty array, never null, when the caller holds no permission.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';
import type { PermissionInfo } from '../src/index.js';

const own: PermissionInfo[] = [
    { name: 'kv:get', resource: 'kv', action: 'get', scope: 'self' },
    { name: 'permissions:resolve', resource: 'permissions', action: 'resolve', scope: 'tenant-only' },
];

function jsonResponse(body: unknown, status = 200): Response {
    return new Response(JSON.stringify(body), {
        status,
        headers: { 'Content-Type': 'application/json' },
    });
}

async function connectedRestClient(): Promise<RestClient> {
    vi.stubGlobal('fetch', async () => jsonResponse({ status: 'ok' }));
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    return client;
}

describe('roles.listOwnPermissions (REST)', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('GETs /permissions/own and returns its permissions', async () => {
        const client = await connectedRestClient();
        const fetchMock = vi.fn(async (_url: string, _init?: RequestInit) => jsonResponse({ permissions: own }));
        vi.stubGlobal('fetch', fetchMock);

        expect(await client.roles.listOwnPermissions()).toEqual(own);

        expect(fetchMock).toHaveBeenCalledTimes(1);
        const [url, init] = fetchMock.mock.calls[0];
        expect(String(url).endsWith('/permissions/own')).toBe(true);
        expect((init?.method ?? 'GET').toUpperCase()).toBe('GET');
    });

    it('returns an empty array when the server sends null', async () => {
        const client = await connectedRestClient();
        vi.stubGlobal('fetch', async () => jsonResponse({ permissions: null }));

        expect(await client.roles.listOwnPermissions()).toEqual([]);
    });

    it('rejects on a server error', async () => {
        const client = await connectedRestClient();
        vi.stubGlobal('fetch', async () => jsonResponse({ error: 'unauthenticated' }, 401));

        await expect(client.roles.listOwnPermissions()).rejects.toThrow();
    });
});

describe('roles.listOwnPermissions (Wails)', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    function installRoleBinding(fn: () => Promise<unknown>): void {
        vi.stubGlobal('window', { go: { main: { RoleBinding: { ListOwnPermissions: fn } } } });
    }

    it('calls RoleBinding.ListOwnPermissions and returns its list', async () => {
        const fn = vi.fn(async () => own);
        installRoleBinding(fn);

        expect(await new WailsClient().roles.listOwnPermissions()).toEqual(own);
        expect(fn).toHaveBeenCalledTimes(1);
    });

    it('returns an empty array when the binding returns null', async () => {
        installRoleBinding(async () => null);

        expect(await new WailsClient().roles.listOwnPermissions()).toEqual([]);
    });

    it('rejects with the binding error', async () => {
        installRoleBinding(async () => {
            throw new Error('qrdb: roles: no RBAC client available on the active connection');
        });

        await expect(new WailsClient().roles.listOwnPermissions()).rejects.toThrow('no RBAC client');
    });
});
