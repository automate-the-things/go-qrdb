/**
 * Copyright (c) 2026 Jeremy Hahn
 * Copyright (c) 2026 Automate The Things, LLC
 *
 * This file is part of go-qrdb.
 *
 * go-qrdb is dual-licensed:
 *
 * 1. GNU Affero General Public License v3.0 (AGPL-3.0)
 *    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
 *
 * 2. Commercial License
 *    Contact licensing@automatethethings.com for commercial licensing options.
 *
 * Contract tests for the user client's lifecycle and lookup methods
 * (issue #1892): activatePending, suspend, unsuspend, getUserByUsername and
 * getUserByEmail, on both RestClient (the routes in pkg/api/rest/server.go
 * and the shapes of pkg/api/rest/handlers_users.go) and WailsClient (the
 * UserBinding methods in cmd/qrdb/bindings_users.go).
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';

interface CapturedRequest {
    url: string;
    method: string;
    body: unknown;
}

const WIRE_USER = {
    id: '42',
    username: 'alice',
    email: 'alice@example.com',
    tenant_id: 'acme',
    role_ids: [],
    lifecycle: 'active',
};

function installMockFetch(responseBody: unknown): CapturedRequest[] {
    const calls: CapturedRequest[] = [];
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
        const url = typeof input === 'string' ? input : (input as URL).toString();
        let body: unknown = undefined;
        if (typeof init?.body === 'string') body = JSON.parse(init.body);
        calls.push({ url, method: init?.method ?? 'GET', body });
        return new Response(JSON.stringify(responseBody), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
        });
    });
    return calls;
}

async function connectedRest(): Promise<RestClient> {
    installMockFetch({ status: 'ok' });
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    return client;
}

describe('RestClient users lifecycle and lookup', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('activatePending POSTs /users/{id}/activate and returns the user', async () => {
        const client = await connectedRest();
        const calls = installMockFetch(WIRE_USER);
        const u = await client.users.activatePending('42');
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/users/42/activate');
        expect(u.username).toBe('alice');
        expect(u.lifecycle).toBe('active');
    });

    it('suspend POSTs /users/{id}/suspend', async () => {
        const client = await connectedRest();
        const calls = installMockFetch({ status: 'ok' });
        await client.users.suspend('42');
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/users/42/suspend');
    });

    it('unsuspend POSTs /users/{id}/unsuspend', async () => {
        const client = await connectedRest();
        const calls = installMockFetch({ status: 'ok' });
        await client.users.unsuspend('42');
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/users/42/unsuspend');
    });

    it('getUserByUsername GETs /users/by-username/{username}, tenantID only when given', async () => {
        const client = await connectedRest();
        const calls = installMockFetch(WIRE_USER);
        const u = await client.users.getUserByUsername('al ice');
        await client.users.getUserByUsername('alice', 'acme');
        expect(calls).toHaveLength(2);
        expect(calls[0].method).toBe('GET');
        const first = new URL(calls[0].url);
        expect(first.pathname).toBe('/users/by-username/al%20ice');
        expect(first.searchParams.has('tenantID')).toBe(false);
        expect(new URL(calls[1].url).searchParams.get('tenantID')).toBe('acme');
        expect(u.tenantId).toBe('acme');
    });

    it('getUserByEmail POSTs /users/lookup with email and tenant_id', async () => {
        const client = await connectedRest();
        const calls = installMockFetch(WIRE_USER);
        const u = await client.users.getUserByEmail('alice@example.com');
        await client.users.getUserByEmail('alice@example.com', 'acme');
        expect(calls).toHaveLength(2);
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/users/lookup');
        expect(calls[0].body).toEqual({ email: 'alice@example.com' });
        expect(calls[1].body).toEqual({ email: 'alice@example.com', tenant_id: 'acme' });
        expect(u.email).toBe('alice@example.com');
    });
});

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installUserBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { UserBinding: binding } } });
}

describe('WailsClient users lifecycle and lookup', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('activatePending calls UserBinding.ActivatePending with the id', async () => {
        const fn = vi.fn<BindingFn>().mockResolvedValue({ id: '42', username: 'alice', lifecycle: 'active' });
        installUserBinding({ ActivatePending: fn });
        const u = await new WailsClient().users.activatePending('42');
        expect(fn).toHaveBeenCalledWith('42');
        expect(u.lifecycle).toBe('active');
    });

    it('suspend calls UserBinding.Suspend with the id', async () => {
        const fn = vi.fn<BindingFn>().mockResolvedValue(undefined);
        installUserBinding({ Suspend: fn });
        await new WailsClient().users.suspend('42');
        expect(fn).toHaveBeenCalledWith('42');
    });

    it('unsuspend calls UserBinding.Unsuspend with the id', async () => {
        const fn = vi.fn<BindingFn>().mockResolvedValue(undefined);
        installUserBinding({ Unsuspend: fn });
        await new WailsClient().users.unsuspend('42');
        expect(fn).toHaveBeenCalledWith('42');
    });

    it('getUserByUsername calls UserBinding.GetByUsername(tenantID, username)', async () => {
        const fn = vi.fn<BindingFn>().mockResolvedValue({ id: '42', username: 'alice' });
        installUserBinding({ GetByUsername: fn });
        const client = new WailsClient();
        const u = await client.users.getUserByUsername('alice');
        await client.users.getUserByUsername('alice', 'acme');
        expect(fn).toHaveBeenNthCalledWith(1, '', 'alice');
        expect(fn).toHaveBeenNthCalledWith(2, 'acme', 'alice');
        expect(u.username).toBe('alice');
    });

    it('list sends the tenant and returns each user as the SDK User type', async () => {
        // UserBinding.List returns sdk/go/transport.ListUsersResponse: users
        // carry tenant_id and role_ids, the page has_more.
        const fn = vi.fn<BindingFn>().mockResolvedValue({
            users: [{ id: '42', username: 'erin', tenant_id: 'acme', role_ids: ['r1'], system: false }],
            total: 1,
            has_more: false,
        });
        installUserBinding({ List: fn });
        const client = new WailsClient();
        const resp = await client.users.list({ tenantId: 'acme', page: 1 });
        expect(fn).toHaveBeenCalledWith({ tenant_id: 'acme', page: 1 });
        expect(resp.hasMore).toBe(false);
        expect(resp.users[0].tenantId).toBe('acme');
        expect(resp.users[0].roleIds).toEqual(['r1']);
        expect(resp.users[0]).not.toHaveProperty('tenantID');
    });

    it('getUserByEmail calls UserBinding.GetByEmail(tenantID, email)', async () => {
        const fn = vi.fn<BindingFn>().mockResolvedValue({ id: '42', username: 'alice' });
        installUserBinding({ GetByEmail: fn });
        const client = new WailsClient();
        await client.users.getUserByEmail('alice@example.com');
        await client.users.getUserByEmail('alice@example.com', 'acme');
        expect(fn).toHaveBeenNthCalledWith(1, '', 'alice@example.com');
        expect(fn).toHaveBeenNthCalledWith(2, 'acme', 'alice@example.com');
    });

    it('a Go error string from the binding rejects as an Error', async () => {
        installUserBinding({ GetByUsername: () => Promise.reject('user not found') });
        await expect(new WailsClient().users.getUserByUsername('nobody')).rejects.toThrow(/not found/);
    });
});
