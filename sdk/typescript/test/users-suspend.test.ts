// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// users.suspend/unsuspend hit their own routes, distinct from disable/enable:
// a suspension needs users:suspend and records a suspended lifecycle.

import { describe, it, expect, vi, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';

async function connected(calls: { path: string; method: string }[]): Promise<RestClient> {
    vi.stubGlobal('fetch', async () => new Response(JSON.stringify({ status: 'ok' }), { status: 200 }));
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
        calls.push({ path: new URL(String(input)).pathname, method: init?.method ?? 'GET' });
        return new Response(null, { status: 204 });
    });
    return client;
}

afterEach(() => {
    vi.unstubAllGlobals();
});

describe('users suspend/unsuspend (REST)', () => {
    it('POSTs /users/{id}/suspend and /users/{id}/unsuspend, not disable/enable', async () => {
        const calls: { path: string; method: string }[] = [];
        const client = await connected(calls);
        await client.users.suspend('18446744073709551615');
        await client.users.unsuspend('18446744073709551615');
        expect(calls).toEqual([
            { path: '/users/18446744073709551615/suspend', method: 'POST' },
            { path: '/users/18446744073709551615/unsuspend', method: 'POST' },
        ]);
    });

    it('escapes the user ID', async () => {
        const calls: { path: string; method: string }[] = [];
        const client = await connected(calls);
        await client.users.suspend('a/b');
        expect(calls[0]?.path).toBe('/users/a%2Fb/suspend');
    });
});
